package org.example.cluster.entity;

import org.apache.pekko.Done;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.Behavior;
import org.apache.pekko.actor.typed.RecipientRef;
import org.apache.pekko.actor.typed.javadsl.ActorContext;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.actor.typed.javadsl.TimerScheduler;
import org.apache.pekko.cluster.sharding.typed.javadsl.ClusterSharding;
import org.apache.pekko.cluster.sharding.typed.javadsl.EntityRef;
import org.apache.pekko.cluster.sharding.typed.javadsl.EntityTypeKey;
import org.apache.pekko.pattern.StatusReply;
import org.apache.pekko.persistence.typed.PersistenceId;
import org.apache.pekko.persistence.typed.RecoveryCompleted;
import org.apache.pekko.persistence.typed.javadsl.*;
import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.typesafe.config.Config;
import org.example.model.Applicant;
import org.example.cluster.reliability.CascadeKind;
import org.example.cluster.reliability.OutboxEntry;
import org.example.model.PriorityEntry;
import org.example.protocol.event.ApplicantEvent;
import org.example.protocol.command.ApplicantCommand;
import org.example.protocol.command.OfferCommand;
import org.example.protocol.CborSerializable;
import org.example.cluster.coordination.InFlightCounter;
import org.example.cluster.reliability.CascadeOutbox;

import java.time.Duration;
import java.util.*;

public class ApplicantActor
        extends EventSourcedBehavior<ApplicantCommand, ApplicantEvent, ApplicantActor.State> {

    // Cluster Sharding type key — sharding spawns one ApplicantActor per entity id on demand.
    public static final EntityTypeKey<ApplicantCommand> ENTITY_KEY =
            EntityTypeKey.create(ApplicantCommand.class, "Applicant");

    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public static class State implements CborSerializable {
        public Applicant applicant;
        // Ascending by priorityIndex; first() = highest-priority offer.
        public TreeSet<PriorityEntry> priorityQueue = new TreeSet<>();
        public UUID currentOfferId = null;
        // Reliable-delivery bookkeeping: outgoing sends plus inbound dedup.
        public CascadeOutbox outbox = new CascadeOutbox();

        public State() {}

        public State(Applicant applicant) {
            this.applicant = applicant;
        }
    }

    private final UUID id;
    private final ActorContext<ApplicantCommand> context;
    // The producer's own in-flight stripe; null disables counter reporting.
    private final RecipientRef<InFlightCounter.Command> counter;

    // No-counter overload used by tests and by existing sharding init without a counter.
    public static Behavior<ApplicantCommand> create(String entityId) {
        return create(entityId, null);
    }

    public static Behavior<ApplicantCommand> create(String entityId,
                                                     RecipientRef<InFlightCounter.Command> counter) {
        return Behaviors.withTimers(timers ->
                Behaviors.setup(ctx -> new ApplicantActor(entityId, ctx, timers, counter)));
    }

    private ApplicantActor(String entityId, ActorContext<ApplicantCommand> context,
                           TimerScheduler<ApplicantCommand> timers,
                           RecipientRef<InFlightCounter.Command> counter) {
        super(PersistenceId.of(ENTITY_KEY.name(), entityId));
        this.id = UUID.fromString(entityId);
        this.context = context;
        this.counter = counter;

        Config config = context.getSystem().settings().config();
        Duration resend = config.hasPath("app.cascade.resend-interval")
                ? config.getDuration("app.cascade.resend-interval")
                : Duration.ofSeconds(2);
        timers.startTimerWithFixedDelay(new ApplicantCommand.RedeliverTick(), resend);
    }

    @Override
    public State emptyState() {
        return new State(null);
    }

    @Override
    public RetentionCriteria retentionCriteria() {
        return RetentionCriteria.snapshotEvery(100, 2);
    }

    @Override
    public CommandHandler<ApplicantCommand, ApplicantEvent, State> commandHandler() {
        return newCommandHandlerBuilder()
                .forAnyState()
                .onCommand(ApplicantCommand.Initialize.class,          this::onInitialize)
                .onCommand(ApplicantCommand.AddPriorityEntry.class,    this::onAddPriorityEntry)
                .onCommand(ApplicantCommand.GetStatus.class,           this::onGetStatus)
                .onCommand(ApplicantCommand.DeliverCascade.class,      this::onDeliverCascade)
                .onCommand(ApplicantCommand.CascadeAck.class,          this::onCascadeAck)
                .onCommand(ApplicantCommand.RedeliverTick.class,       this::onRedeliverTick)
                .build();
    }

    private Effect<ApplicantEvent, State> onInitialize(State state, ApplicantCommand.Initialize cmd) {
        if (state.applicant != null) {
            return Effect().none().thenReply(cmd.replyTo(), s -> StatusReply.error("Already initialized"));
        }
        return Effect()
                .persist(new ApplicantEvent.Registered(cmd.id(), cmd.examScore()))
                .thenReply(cmd.replyTo(), s -> StatusReply.success(Done.getInstance()));
    }

    private Effect<ApplicantEvent, State> onAddPriorityEntry(State state, ApplicantCommand.AddPriorityEntry cmd) {
        // Priorities are add-only in strict order: the next index must be size()+1 (no gaps or dupes).
        int expectedIndex = state.priorityQueue.size() + 1;
        if (cmd.entry().priorityIndex() != expectedIndex) {
            return Effect().none().thenReply(cmd.replyTo(), s -> StatusReply.error(
                    "Priorities must be added in order: expected priorityIndex "
                            + expectedIndex + " but got " + cmd.entry().priorityIndex()));
        }

        boolean wasEmpty   = state.priorityQueue.isEmpty();
        boolean isUnplaced = state.currentOfferId == null;
        double  examScore  = state.applicant.examScore();

        List<ApplicantEvent> events = new ArrayList<>();
        events.add(new ApplicantEvent.PriorityAdded(cmd.entry()));

        OutboxEntry enqueued = null;
        if (isUnplaced && wasEmpty) {
            events.add(new ApplicantEvent.PlacedAt(cmd.entry().offerId()));
            enqueued = state.outbox.nextEntry(0, cmd.entry().offerId(),
                    CascadeKind.APPLY_FOR_OFFER, examScore, cmd.entry().priorityIndex());
            events.add(new ApplicantEvent.OutboxEnqueued(enqueued));
        }

        final OutboxEntry toSend = enqueued;
        return Effect()
                .persist(events)
                .thenRun((State s) -> {
                    if (toSend != null) {
                        sendCascade(toSend);
                        reconcileCounter(s);
                    }
                })
                .thenReply(cmd.replyTo(), s -> StatusReply.success(Done.getInstance()));
    }

    private Effect<ApplicantEvent, State> onGetStatus(State state, ApplicantCommand.GetStatus cmd) {
        if (state.applicant == null) {
            return Effect().none().thenReply(cmd.replyTo(), s -> StatusReply.error("Not found"));
        }
        return Effect().none().thenReply(cmd.replyTo(), s -> StatusReply.success(
                new ApplicantCommand.Status(
                        s.applicant.examScore(),
                        s.currentOfferId,
                        new ArrayList<>(s.priorityQueue))));
    }

    private Effect<ApplicantEvent, State> onDeliverCascade(State state, ApplicantCommand.DeliverCascade cmd) {
        UUID producerId = cmd.producerId(); // the offer that evicted us
        long seqNr = cmd.seqNr();

        // Duplicate redelivery: re-ack only, never reprocess.
        if (state.outbox.isDuplicate(producerId, seqNr)) {
            return Effect().none().thenRun((State s) -> ackToOffer(producerId, seqNr));
        }

        if (cmd.kind() != CascadeKind.REMOVE_FROM_RATINGS) {
            // An applicant only legitimately receives REMOVE_FROM_RATINGS; ack-and-ignore the rest.
            context.getLog().warn("ApplicantActor {} got unexpected cascade kind {} from {}", id, cmd.kind(), producerId);
            return Effect().persist(new ApplicantEvent.CascadeProcessed(producerId, seqNr))
                    .thenRun((State s) -> ackToOffer(producerId, seqNr));
        }
        return processRemoveFromRatings(state, producerId, seqNr);
    }

    private Effect<ApplicantEvent, State> processRemoveFromRatings(State state, UUID offerId, long seqNr) {
        List<ApplicantEvent> events = new ArrayList<>();
        OutboxEntry enqueued = null;

        if (state.applicant != null && offerId.equals(state.currentOfferId)) {
            // Evicted from our placement — advance strictly DOWN to the next priority. The displaced
            // entry is kept (the list is add-only history), so we never re-apply to a higher offer.
            double examScore = state.applicant.examScore();
            events.add(new ApplicantEvent.Displaced(offerId));

            PriorityEntry displaced = findByOfferId(state.priorityQueue, offerId);
            PriorityEntry next = displaced == null ? null : state.priorityQueue.higher(displaced);

            if (next != null) {
                events.add(new ApplicantEvent.PlacedAt(next.offerId()));
                enqueued = state.outbox.nextEntry(0, next.offerId(),
                        CascadeKind.APPLY_FOR_OFFER, examScore, next.priorityIndex());
                events.add(new ApplicantEvent.OutboxEnqueued(enqueued));
            } else {
                events.add(new ApplicantEvent.Unplaced());
            }
        }
        // else: stale/duplicate placement state — no domain effect, but still advance dedup + ack.

        events.add(new ApplicantEvent.CascadeProcessed(offerId, seqNr));

        final OutboxEntry toSend = enqueued;
        return Effect()
                .persist(events)
                .thenRun((State s) -> {
                    ackToOffer(offerId, seqNr);   // ack-after-persist = "durably processed"
                    if (toSend != null) sendCascade(toSend);
                    if (toSend != null) reconcileCounter(s);
                });
    }

    private Effect<ApplicantEvent, State> onCascadeAck(State state, ApplicantCommand.CascadeAck cmd) {
        if (!state.outbox.isPending(cmd.seqNr())) {
            return Effect().none(); // duplicate / late ack for an already-removed entry
        }
        return Effect()
                .persist(new ApplicantEvent.OutboxAcked(cmd.seqNr()))
                .thenRun((State s) -> {
                    redeliverHeads(s);
                    reconcileCounter(s); // outbox shrank (or emptied); update counter
                });
    }

    private Effect<ApplicantEvent, State> onRedeliverTick(State state, ApplicantCommand.RedeliverTick cmd) {
        if (state.outbox.hasPending()) {
            return Effect().none().thenRun((State s) -> {
                redeliverHeads(s);
                reconcileCounter(s); // periodic backstop reconcile
            });
        }
        return Effect().none();
    }

    private void redeliverHeads(State state) {
        for (OutboxEntry e : state.outbox.sendableHeads()) {
            sendCascade(e);
        }
    }

    // ApplicantActor only ever produces APPLY_FOR_OFFER, addressed to an offer.
    private void sendCascade(OutboxEntry e) {
        EntityRef<OfferCommand> target = ClusterSharding.get(context.getSystem())
                .entityRefFor(OfferActor.ENTITY_KEY, e.destId().toString());
        target.tell(new OfferCommand.DeliverCascade(
                id, e.seqNr(), e.kind(), e.examScore(), e.priorityIndex()));
    }

    private void ackToOffer(UUID offerId, long seqNr) {
        ClusterSharding.get(context.getSystem())
                .entityRefFor(OfferActor.ENTITY_KEY, offerId.toString())
                .tell(new OfferCommand.CascadeAck(seqNr));
    }

    @Override
    public EventHandler<State, ApplicantEvent> eventHandler() {
        return newEventHandlerBuilder()
                .forAnyState()
                .onEvent(ApplicantEvent.Registered.class,        this::applyRegistered)
                .onEvent(ApplicantEvent.PriorityAdded.class,     this::applyPriorityAdded)
                .onEvent(ApplicantEvent.PlacedAt.class,          this::applyPlacedAt)
                .onEvent(ApplicantEvent.Displaced.class,         this::applyDisplaced)
                .onEvent(ApplicantEvent.Unplaced.class,          this::applyUnplaced)
                .onEvent(ApplicantEvent.OutboxEnqueued.class,    this::applyOutboxEnqueued)
                .onEvent(ApplicantEvent.OutboxAcked.class,       this::applyOutboxAcked)
                .onEvent(ApplicantEvent.CascadeProcessed.class,  this::applyCascadeProcessed)
                .build();
    }

    private State applyRegistered(State state, ApplicantEvent.Registered evt) {
        state.applicant = new Applicant(evt.id(), evt.examScore());
        return state;
    }

    private State applyPriorityAdded(State state, ApplicantEvent.PriorityAdded evt) {
        state.priorityQueue.add(evt.entry());
        return state;
    }

    private State applyPlacedAt(State state, ApplicantEvent.PlacedAt evt) {
        state.currentOfferId = evt.offerId();
        return state;
    }

    private State applyDisplaced(State state, ApplicantEvent.Displaced evt) {
        // Eviction clears the live placement only; the priority entry is kept (add-only history), so a
        // displaced applicant doesn't look as if they never applied.
        if (evt.offerId().equals(state.currentOfferId)) {
            state.currentOfferId = null;
        }
        return state;
    }

    private State applyUnplaced(State state, ApplicantEvent.Unplaced evt) {
        state.currentOfferId = null;
        return state;
    }

    private State applyOutboxEnqueued(State state, ApplicantEvent.OutboxEnqueued evt) {
        state.outbox.applyEnqueued(evt.entry());
        return state;
    }

    private State applyOutboxAcked(State state, ApplicantEvent.OutboxAcked evt) {
        state.outbox.applyAcked(evt.seqNr());
        return state;
    }

    private State applyCascadeProcessed(State state, ApplicantEvent.CascadeProcessed evt) {
        state.outbox.applyProcessed(evt.producerId(), evt.seqNr());
        return state;
    }

    @Override
    public SignalHandler<State> signalHandler() {
        return newSignalHandlerBuilder()
                .onSignal(RecoveryCompleted.class, (state, signal) -> {
                    redeliverHeads(state);
                    if (state.outbox.hasPending()) reconcileCounter(state);
                })
                .build();
    }

    private static PriorityEntry findByOfferId(TreeSet<PriorityEntry> queue, UUID offerId) {
        return queue.stream().filter(e -> e.offerId().equals(offerId)).findFirst().orElse(null);
    }

    private void reconcileCounter(State s) {
        if (counter != null) {
            counter.tell(new InFlightCounter.Reconcile(
                    id.toString(), s.outbox.outboxVersion, s.outbox.pendingSeqNrs()));
        }
    }
}