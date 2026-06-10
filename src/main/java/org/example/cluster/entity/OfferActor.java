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
import org.example.cluster.reliability.CascadeKind;
import org.example.model.Offer;
import org.example.cluster.reliability.OutboxEntry;
import org.example.model.RatedEntry;
import org.example.protocol.event.OfferEvent;
import org.example.protocol.command.ApplicantCommand;
import org.example.protocol.command.OfferCommand;
import org.example.protocol.CborSerializable;
import org.example.cluster.coordination.InFlightCounter;
import org.example.cluster.reliability.CascadeOutbox;

import java.time.Duration;
import java.util.*;

public class OfferActor
        extends EventSourcedBehavior<OfferCommand, OfferEvent, OfferActor.State> {

    // Cluster Sharding type key — sharding spawns one OfferActor per entity id on demand.
    public static final EntityTypeKey<OfferCommand> ENTITY_KEY =
            EntityTypeKey.create(OfferCommand.class, "Offer");

    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public static class State implements CborSerializable {
        public Offer offer;
        // Descending by examScore; first() = highest score, last() = lowest (eviction candidate).
        public TreeSet<RatedEntry> ratedList = new TreeSet<>();
        // Reliable-delivery bookkeeping: outgoing sends plus inbound dedup.
        public CascadeOutbox outbox = new CascadeOutbox();

        public State() {}

        public State(Offer offer) {
            this.offer = offer;
        }
    }

    private final UUID id;
    private final ActorContext<OfferCommand> context;
    // The producer's own in-flight stripe; null disables counter reporting.
    private final RecipientRef<InFlightCounter.Command> counter;

    // No-counter overload used by tests and existing sharding init without a counter.
    public static Behavior<OfferCommand> create(String entityId) {
        return create(entityId, null);
    }

    public static Behavior<OfferCommand> create(String entityId,
                                                 RecipientRef<InFlightCounter.Command> counter) {
        return Behaviors.withTimers(timers ->
                Behaviors.setup(ctx -> new OfferActor(entityId, ctx, timers, counter)));
    }

    private OfferActor(String entityId, ActorContext<OfferCommand> context,
                       TimerScheduler<OfferCommand> timers,
                       RecipientRef<InFlightCounter.Command> counter) {
        super(PersistenceId.of(ENTITY_KEY.name(), entityId));
        this.id = UUID.fromString(entityId);
        this.context = context;
        this.counter = counter;

        Config config = context.getSystem().settings().config();
        Duration resend = config.hasPath("app.cascade.resend-interval")
                ? config.getDuration("app.cascade.resend-interval")
                : Duration.ofSeconds(2);
        timers.startTimerWithFixedDelay(new OfferCommand.RedeliverTick(), resend);
    }

    @Override
    public State emptyState() {
        return new State(null);
    }

    @Override
    public RetentionCriteria retentionCriteria() {
        return RetentionCriteria.snapshotEvery(50, 2);
    }

    @Override
    public CommandHandler<OfferCommand, OfferEvent, State> commandHandler() {
        return newCommandHandlerBuilder()
                .forAnyState()
                .onCommand(OfferCommand.Initialize.class,     this::onInitialize)
                .onCommand(OfferCommand.GetRatings.class,      this::onGetRatings)
                .onCommand(OfferCommand.DeliverCascade.class,  this::onDeliverCascade)
                .onCommand(OfferCommand.CascadeAck.class,      this::onCascadeAck)
                .onCommand(OfferCommand.RedeliverTick.class,   this::onRedeliverTick)
                .build();
    }

    private Effect<OfferEvent, State> onInitialize(State state, OfferCommand.Initialize cmd) {
        if (state.offer != null) {
            return Effect().none().thenReply(cmd.replyTo(), s -> StatusReply.error("Already initialized"));
        }
        return Effect()
                .persist(new OfferEvent.Registered(cmd.id(), cmd.name(), cmd.seatLimit()))
                .thenReply(cmd.replyTo(), s -> StatusReply.success(Done.getInstance()));
    }

    private Effect<OfferEvent, State> onGetRatings(State state, OfferCommand.GetRatings cmd) {
        return Effect().none().thenReply(cmd.replyTo(), s -> new ArrayList<>(s.ratedList));
    }

    private Effect<OfferEvent, State> onDeliverCascade(State state, OfferCommand.DeliverCascade cmd) {
        UUID producerId = cmd.producerId();
        long seqNr = cmd.seqNr();

        // Duplicate redelivery of an already-processed message: re-ack only, never reprocess.
        if (state.outbox.isDuplicate(producerId, seqNr)) {
            return Effect().none().thenRun((State s) -> ackToApplicant(producerId, seqNr));
        }

        return switch (cmd.kind()) {
            case APPLY_FOR_OFFER -> processApplyForOffer(state, cmd);
            // An offer only legitimately gets APPLY_FOR_OFFER; ack-and-ignore the rest so the outbox drains.
            case REMOVE_FROM_RATINGS -> {
                context.getLog().warn("OfferActor {} got unexpected cascade kind {} from {}", id, cmd.kind(), producerId);
                yield Effect().persist(new OfferEvent.CascadeProcessed(producerId, seqNr))
                        .thenRun((State s) -> ackToApplicant(producerId, seqNr));
            }
        };
    }

    private Effect<OfferEvent, State> processApplyForOffer(State state, OfferCommand.DeliverCascade cmd) {
        UUID applicantId = cmd.producerId();
        long seqNr = cmd.seqNr();

        if (state.offer == null) {
            // Defensive guard for an uninitialized offer (existence is checked when the priority is added):
            // ack-and-ignore rather than crash, which would retry forever under redelivery and block quiescence.
            context.getLog().warn("Ignoring ApplyForOffer for uninitialized offer {} from applicant {}",
                    id, applicantId);
            return Effect()
                    .persist(new OfferEvent.CascadeProcessed(applicantId, seqNr))
                    .thenRun((State s) -> ackToApplicant(applicantId, seqNr));
        }

        List<OfferEvent> events = new ArrayList<>();
        events.add(new OfferEvent.ApplicantRated(applicantId, cmd.examScore()));

        UUID evictedId = null;
        if (state.ratedList.size() >= state.offer.seatLimit()) {
            RatedEntry newEntry        = new RatedEntry(applicantId, cmd.examScore());
            RatedEntry existingWeakest = state.ratedList.last();

            // The weakest entry is evicted — the newcomer itself if it ranks lowest, else the prior weakest.
            evictedId = newEntry.compareTo(existingWeakest) > 0
                    ? applicantId
                    : existingWeakest.applicantId();
            events.add(new OfferEvent.ApplicantEvicted(evictedId));
        }

        // Enqueue the eviction's outbox send in the SAME persist, so eviction and its notice are atomic.
        OutboxEntry enqueued = null;
        if (evictedId != null) {
            enqueued = state.outbox.nextEntry(0, evictedId, CascadeKind.REMOVE_FROM_RATINGS, 0.0, 0);
            events.add(new OfferEvent.OutboxEnqueued(enqueued));
        }

        events.add(new OfferEvent.CascadeProcessed(applicantId, seqNr));

        final OutboxEntry toSend = enqueued;
        return Effect()
                .persist(events)
                .thenRun((State s) -> {
                    ackToApplicant(applicantId, seqNr);   // ack-after-persist = "durably processed"
                    if (toSend != null) {
                        sendCascade(toSend);
                        reconcileCounter(s);
                    }
                });
    }

    private Effect<OfferEvent, State> onCascadeAck(State state, OfferCommand.CascadeAck cmd) {
        if (!state.outbox.isPending(cmd.seqNr())) {
            return Effect().none(); // duplicate / late ack for an already-removed entry
        }
        return Effect()
                .persist(new OfferEvent.OutboxAcked(cmd.seqNr()))
                .thenRun((State s) -> {
                    redeliverHeads(s); // acking the head releases the next entry for that destination
                    reconcileCounter(s); // outbox shrank (or emptied); update counter
                });
    }

    private Effect<OfferEvent, State> onRedeliverTick(State state, OfferCommand.RedeliverTick cmd) {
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

    // OfferActor only ever produces REMOVE_FROM_RATINGS, addressed to an applicant entity.
    private void sendCascade(OutboxEntry e) {
        EntityRef<ApplicantCommand> target = ClusterSharding.get(context.getSystem())
                .entityRefFor(ApplicantActor.ENTITY_KEY, e.destId().toString());
        target.tell(new ApplicantCommand.DeliverCascade(
                id, e.seqNr(), e.kind(), e.examScore(), e.priorityIndex()));
    }

    private void ackToApplicant(UUID applicantId, long seqNr) {
        ClusterSharding.get(context.getSystem())
                .entityRefFor(ApplicantActor.ENTITY_KEY, applicantId.toString())
                .tell(new ApplicantCommand.CascadeAck(seqNr));
    }

    @Override
    public EventHandler<State, OfferEvent> eventHandler() {
        return newEventHandlerBuilder()
                .forAnyState()
                .onEvent(OfferEvent.Registered.class,        this::applyRegistered)
                .onEvent(OfferEvent.ApplicantRated.class,    this::applyApplicantRated)
                .onEvent(OfferEvent.ApplicantEvicted.class,  this::applyApplicantEvicted)
                .onEvent(OfferEvent.OutboxEnqueued.class,    this::applyOutboxEnqueued)
                .onEvent(OfferEvent.OutboxAcked.class,       this::applyOutboxAcked)
                .onEvent(OfferEvent.CascadeProcessed.class,  this::applyCascadeProcessed)
                .build();
    }

    private State applyRegistered(State state, OfferEvent.Registered evt) {
        state.offer = new Offer(evt.id(), evt.name(), evt.seatLimit());
        return state;
    }

    private State applyApplicantRated(State state, OfferEvent.ApplicantRated evt) {
        state.ratedList.add(new RatedEntry(evt.applicantId(), evt.examScore()));
        return state;
    }

    private State applyApplicantEvicted(State state, OfferEvent.ApplicantEvicted evt) {
        state.ratedList.removeIf(e -> e.applicantId().equals(evt.applicantId()));
        return state;
    }

    private State applyOutboxEnqueued(State state, OfferEvent.OutboxEnqueued evt) {
        state.outbox.applyEnqueued(evt.entry());
        return state;
    }

    private State applyOutboxAcked(State state, OfferEvent.OutboxAcked evt) {
        state.outbox.applyAcked(evt.seqNr());
        return state;
    }

    private State applyCascadeProcessed(State state, OfferEvent.CascadeProcessed evt) {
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

    private void reconcileCounter(State s) {
        if (counter != null) {
            counter.tell(new InFlightCounter.Reconcile(
                    id.toString(), s.outbox.outboxVersion, s.outbox.pendingSeqNrs()));
        }
    }
}