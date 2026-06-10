package org.example.cluster.coordination;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.Behavior;
import org.apache.pekko.actor.typed.javadsl.ActorContext;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.actor.typed.javadsl.TimerScheduler;
import org.apache.pekko.cluster.ddata.Key;
import org.apache.pekko.cluster.ddata.LWWRegister;
import org.apache.pekko.cluster.ddata.LWWRegisterKey;
import org.apache.pekko.cluster.ddata.SelfUniqueAddress;
import org.apache.pekko.cluster.ddata.typed.javadsl.DistributedData;
import org.apache.pekko.cluster.ddata.typed.javadsl.Replicator;
import org.apache.pekko.pattern.StatusReply;
import org.apache.pekko.persistence.typed.PersistenceId;
import org.apache.pekko.persistence.typed.RecoveryCompleted;
import org.apache.pekko.persistence.typed.javadsl.*;
import org.example.protocol.CborSerializable;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

// Cluster-singleton FSM (ACTIVE → FREEZING → QUIESCENT → ARCHIVING → ACTIVE) driving freeze, drain detection, and archive.
public class CampaignCoordinator
        extends EventSourcedBehavior<CampaignCoordinator.Command, CampaignCoordinator.Event, CampaignCoordinator.State> {

    public enum Phase { ACTIVE, FREEZING, QUIESCENT, ARCHIVING }

    public static final Key<LWWRegister<String>> PHASE_KEY = LWWRegisterKey.create("campaign-phase");

    public sealed interface Command extends CborSerializable {}

    public record BeginArchive(ActorRef<StatusReply<UUID>> replyTo) implements Command {}
    public record ArchiveComplete(UUID archiveId) implements Command {}
    public record GetPhase(ActorRef<Phase> replyTo) implements Command {}

    // internal
    record DrainCheckTick() implements Command {}
    record DrainCheckResult(long inFlight) implements Command {}
    record DrainTimeout() implements Command {}
    record StartArchive(UUID archiveId) implements Command {}
    @SuppressWarnings("rawtypes")
    record IgnoreUpdateResponse() implements Command {}

    public sealed interface Event extends CborSerializable {}

    public record FreezeBegun(UUID archiveId) implements Event {}
    public record QuiescenceReached() implements Event {}
    public record ArchiveStarted() implements Event {}
    public record ArchiveCompleted() implements Event {}
    public record FreezeAborted(String reason) implements Event {}

    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public static class State implements CborSerializable {
        public Phase phase = Phase.ACTIVE;
        public UUID pendingArchiveId = null;
        public State() {}
    }

    private static final Object DRAIN_CHECK_KEY = "drain-check";
    private static final Object DRAIN_TIMEOUT_KEY = "drain-timeout";

    private final ActorContext<Command> context;
    private final TimerScheduler<Command> timers;
    // Builds a transient behavior that delivers the global in-flight total to replyTo.
    private final Function<ActorRef<Long>, Behavior<InFlightCounter.AggCommand>> totalQueryFactory;
    private final Duration resendInterval;
    private final Duration drainTimeout;
    private final SelfUniqueAddress selfNode;
    private final ActorRef<Replicator.Command> replicator;
    private final ActorRef<Replicator.UpdateResponse<LWWRegister<String>>> ddUpdateAdapter;
    private final ActorRef<Long> drainCheckAdapter;
    private final AtomicReference<Phase> phaseRef;
    // Factory for the transient archive worker; null in test environments that omit archive infra.
    private final Function<UUID, Behavior<ArchiveCoordinator.Command>> archiveWorkerFactory;

    // Transient drain-watcher state — not persisted; reset on recovery entry.
    private Instant firstZeroAt = null;

    public static Behavior<Command> create(
            Function<ActorRef<Long>, Behavior<InFlightCounter.AggCommand>> totalQueryFactory,
            AtomicReference<Phase> phaseRef,
            Duration resendInterval,
            Duration drainTimeout,
            Function<UUID, Behavior<ArchiveCoordinator.Command>> archiveWorkerFactory) {
        return Behaviors.withTimers(timers ->
                Behaviors.setup(ctx ->
                        new CampaignCoordinator(ctx, timers, totalQueryFactory, phaseRef, resendInterval,
                                drainTimeout, archiveWorkerFactory)));
    }

    @SuppressWarnings("unchecked")
    private CampaignCoordinator(
            ActorContext<Command> context,
            TimerScheduler<Command> timers,
            Function<ActorRef<Long>, Behavior<InFlightCounter.AggCommand>> totalQueryFactory,
            AtomicReference<Phase> phaseRef,
            Duration resendInterval,
            Duration drainTimeout,
            Function<UUID, Behavior<ArchiveCoordinator.Command>> archiveWorkerFactory) {
        super(PersistenceId.ofUniqueId("campaign-coordinator"));
        this.context = context;
        this.timers = timers;
        this.totalQueryFactory = totalQueryFactory;
        this.phaseRef = phaseRef;
        this.resendInterval = resendInterval;
        this.drainTimeout = drainTimeout;
        this.selfNode = DistributedData.get(context.getSystem()).selfUniqueAddress();
        this.replicator = DistributedData.get(context.getSystem()).replicator();
        this.ddUpdateAdapter = context.messageAdapter(
                (Class<Replicator.UpdateResponse<LWWRegister<String>>>) (Class<?>) Replicator.UpdateResponse.class,
                ignored -> new IgnoreUpdateResponse());
        this.drainCheckAdapter = context.messageAdapter(Long.class, DrainCheckResult::new);
        this.archiveWorkerFactory = archiveWorkerFactory;
    }

    @Override
    public State emptyState() {
        return new State();
    }

    @Override
    public RetentionCriteria retentionCriteria() {
        return RetentionCriteria.snapshotEvery(20, 2);
    }

    @Override
    public CommandHandler<Command, Event, State> commandHandler() {
        return newCommandHandlerBuilder()
                .forAnyState()
                .onCommand(BeginArchive.class,         this::onBeginArchive)
                .onCommand(ArchiveComplete.class,      this::onArchiveComplete)
                .onCommand(GetPhase.class,             this::onGetPhase)
                .onCommand(DrainCheckTick.class,       this::onDrainCheckTick)
                .onCommand(DrainCheckResult.class,     this::onDrainCheckResult)
                .onCommand(DrainTimeout.class,         this::onDrainTimeout)
                .onCommand(StartArchive.class,         this::onStartArchive)
                .onCommand(IgnoreUpdateResponse.class, (s, c) -> Effect().none())
                .build();
    }

    private Effect<Event, State> onBeginArchive(State state, BeginArchive cmd) {
        if (state.phase != Phase.ACTIVE) {
            return Effect().none().thenReply(cmd.replyTo(),
                    s -> StatusReply.error("Archive already in progress (phase=" + s.phase + ")"));
        }
        UUID archiveId = UUID.randomUUID();
        return Effect()
                .persist(new FreezeBegun(archiveId))
                .thenRun(this::applyTransitionSideEffects)
                .thenReply(cmd.replyTo(), s -> StatusReply.success(s.pendingArchiveId));
    }

    private Effect<Event, State> onArchiveComplete(State state, ArchiveComplete cmd) {
        if (state.phase != Phase.ARCHIVING || !cmd.archiveId().equals(state.pendingArchiveId)) {
            return Effect().none();
        }
        return Effect()
                .persist(new ArchiveCompleted())
                .thenRun(this::applyTransitionSideEffects);
    }

    private Effect<Event, State> onStartArchive(State state, StartArchive cmd) {
        if (state.phase != Phase.QUIESCENT) return Effect().none();
        return Effect()
                .persist(new ArchiveStarted())
                .thenRun(s -> {
                    applyTransitionSideEffects(s);
                    if (archiveWorkerFactory != null) {
                        context.spawnAnonymous(archiveWorkerFactory.apply(cmd.archiveId()));
                    } else {
                        context.getLog().warn("No archive worker factory configured; skipping archive spawn.");
                        context.getSelf().tell(new ArchiveComplete(cmd.archiveId()));
                    }
                });
    }

    private Effect<Event, State> onGetPhase(State state, GetPhase cmd) {
        return Effect().none().thenReply(cmd.replyTo(), s -> s.phase);
    }

    private Effect<Event, State> onDrainCheckTick(State state, DrainCheckTick cmd) {
        if (state.phase != Phase.FREEZING) return Effect().none();
        requestDrainTotal();
        return Effect().none();
    }

    // Spawn a transient aggregator that delivers the global in-flight total to the drain adapter.
    private void requestDrainTotal() {
        context.spawnAnonymous(totalQueryFactory.apply(drainCheckAdapter));
    }

    private Effect<Event, State> onDrainCheckResult(State state, DrainCheckResult cmd) {
        if (state.phase != Phase.FREEZING) return Effect().none();

        // Only an exact zero counts as drained; positive = in-flight, negative = aggregator "incomplete"
        // sentinel. Both reset the stable-zero window, biasing toward overcount (safe) not undercount (fatal).
        if (cmd.inFlight() == 0L) {
            Instant now = Instant.now();
            if (firstZeroAt == null) {
                firstZeroAt = now;
            } else if (!Duration.between(firstZeroAt, now).minus(resendInterval).isNegative()) {
                // Two reads separated by ≥ resend-interval both returned 0 → quiescent.
                return Effect()
                        .persist(new QuiescenceReached())
                        .thenRun(this::applyTransitionSideEffects);
            }
        } else {
            firstZeroAt = null;
        }
        return Effect().none();
    }

    private Effect<Event, State> onDrainTimeout(State state, DrainTimeout cmd) {
        if (state.phase != Phase.FREEZING) return Effect().none();
        return Effect()
                .persist(new FreezeAborted("drain timeout exceeded after " + drainTimeout))
                .thenRun(s -> {
                    context.getLog().warn(
                            "Campaign drain timed out after {}; archive aborted.", drainTimeout);
                    applyTransitionSideEffects(s);
                });
    }

    @Override
    public EventHandler<State, Event> eventHandler() {
        return newEventHandlerBuilder()
                .forAnyState()
                .onEvent(FreezeBegun.class,       this::applyFreezeBegun)
                .onEvent(QuiescenceReached.class, this::applyQuiescenceReached)
                .onEvent(ArchiveStarted.class,    this::applyArchiveStarted)
                .onEvent(ArchiveCompleted.class,  this::applyArchiveCompleted)
                .onEvent(FreezeAborted.class,     this::applyFreezeAborted)
                .build();
    }

    private State applyFreezeBegun(State state, FreezeBegun evt) {
        state.phase = Phase.FREEZING;
        state.pendingArchiveId = evt.archiveId();
        return state;
    }

    private State applyQuiescenceReached(State state, QuiescenceReached evt) {
        state.phase = Phase.QUIESCENT;
        return state;
    }

    private State applyArchiveStarted(State state, ArchiveStarted evt) {
        state.phase = Phase.ARCHIVING;
        return state;
    }

    private State applyArchiveCompleted(State state, ArchiveCompleted evt) {
        state.phase = Phase.ACTIVE;
        state.pendingArchiveId = null;
        return state;
    }

    private State applyFreezeAborted(State state, FreezeAborted evt) {
        state.phase = Phase.ACTIVE;
        state.pendingArchiveId = null;
        return state;
    }

    @Override
    public SignalHandler<State> signalHandler() {
        return newSignalHandlerBuilder()
                .onSignal(RecoveryCompleted.class, (state, signal) -> {
                    // Re-publish phase on recovery and restart any in-progress drain or archive.
                    publishPhase(state.phase);
                    phaseRef.set(state.phase);
                    if (state.phase == Phase.FREEZING) {
                        startDrainWatcher();
                    } else if (state.phase == Phase.QUIESCENT) {
                        // Crashed between QUIESCENT and ARCHIVING — re-trigger the archive spawn.
                        context.getSelf().tell(new StartArchive(state.pendingArchiveId));
                    }
                })
                .build();
    }

    private void applyTransitionSideEffects(State state) {
        phaseRef.set(state.phase);
        publishPhase(state.phase);
        switch (state.phase) {
            case FREEZING -> startDrainWatcher();
            case QUIESCENT -> {
                stopDrainWatcher();
                context.getSelf().tell(new StartArchive(state.pendingArchiveId));
            }
            case ACTIVE -> stopDrainWatcher();
            case ARCHIVING -> {}
        }
    }

    private void startDrainWatcher() {
        firstZeroAt = null;
        timers.startTimerWithFixedDelay(DRAIN_CHECK_KEY, new DrainCheckTick(), resendInterval);
        timers.startSingleTimer(DRAIN_TIMEOUT_KEY, new DrainTimeout(), drainTimeout);
        requestDrainTotal();
    }

    private void stopDrainWatcher() {
        timers.cancel(DRAIN_CHECK_KEY);
        timers.cancel(DRAIN_TIMEOUT_KEY);
        firstZeroAt = null;
    }

    private void publishPhase(Phase phase) {
        replicator.tell(new Replicator.Update<>(
                PHASE_KEY,
                LWWRegister.create(selfNode, Phase.ACTIVE.name()),
                Replicator.writeLocal(),
                ddUpdateAdapter,
                reg -> reg.withValue(selfNode, phase.name())));
    }
}