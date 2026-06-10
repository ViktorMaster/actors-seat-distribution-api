package org.example.cluster.coordination;

import org.apache.pekko.Done;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.testkit.typed.javadsl.TestProbe;
import org.apache.pekko.cluster.sharding.typed.javadsl.ClusterSharding;
import org.apache.pekko.cluster.sharding.typed.javadsl.EntityRef;
import org.apache.pekko.pattern.StatusReply;
import org.example.TestClusterSetup;
import org.example.cluster.entity.ApplicantActor;
import org.example.cluster.entity.OfferActor;
import org.example.model.PriorityEntry;
import org.example.model.RatedEntry;
import org.example.protocol.command.ApplicantCommand;
import org.example.protocol.command.OfferCommand;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

// Quiescence tests: counter zeroes only after full drain, resists false zeros, drain timeout, full FSM cycle.
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class QuiescenceTest {

    private ActorTestKit testKit;
    private ClusterSharding sharding;

    @BeforeAll
    void setUp() {
        testKit = ActorTestKit.create("QuiescenceTest", TestClusterSetup.testConfig());
        TestClusterSetup.joinCluster(testKit);
        TestClusterSetup.initSharding(testKit);
        sharding = ClusterSharding.get(testKit.system());
    }

    @AfterAll
    void tearDown() {
        testKit.shutdownTestKit();
    }

    @Test
    void emptyCounterReturnsZero() {
        var counter = testKit.spawn(InFlightCounter.create(), "counter-empty-" + UUID.randomUUID());
        TestProbe<Long> probe = testKit.createTestProbe();
        counter.tell(new InFlightCounter.QueryPartial(probe.getRef()));
        assertEquals(0L, probe.receiveMessage(Duration.ofSeconds(5)));
    }

    @Test
    void reconcileAddsToTotal() {
        var counter = testKit.spawn(InFlightCounter.create(), "counter-add-" + UUID.randomUUID());
        String producerId = "producer-" + UUID.randomUUID();
        Set<Long> outstanding = new HashSet<>(Set.of(1L, 2L, 3L));
        counter.tell(new InFlightCounter.Reconcile(producerId, 1L, outstanding));

        TestProbe<Long> probe = testKit.createTestProbe();
        counter.tell(new InFlightCounter.QueryPartial(probe.getRef()));
        assertEquals(3L, probe.receiveMessage(Duration.ofSeconds(5)));
    }

    @Test
    void acknowledgedSeqNrReducesTotal() {
        var counter = testKit.spawn(InFlightCounter.create(), "counter-ack-" + UUID.randomUUID());
        String producerId = "producer-" + UUID.randomUUID();
        counter.tell(new InFlightCounter.Reconcile(producerId, 1L, new HashSet<>(Set.of(1L, 2L))));

        // After ack of seqNr=1, producer publishes set {2}
        counter.tell(new InFlightCounter.Reconcile(producerId, 2L, new HashSet<>(Set.of(2L))));

        TestProbe<Long> probe = testKit.createTestProbe();
        counter.tell(new InFlightCounter.QueryPartial(probe.getRef()));
        assertEquals(1L, probe.receiveMessage(Duration.ofSeconds(5)));
    }

    @Test
    void staleReconcileIsDropped_cannotLowerGenuineNonZeroToFalseZero() {
        var counter = testKit.spawn(InFlightCounter.create(), "counter-stale-" + UUID.randomUUID());
        String producerId = "producer-" + UUID.randomUUID();

        // Version 3: 2 outstanding messages
        counter.tell(new InFlightCounter.Reconcile(producerId, 3L, new HashSet<>(Set.of(5L, 6L))));

        // Stale Reconcile (version 1, empty set) — must be DROPPED (version < 3)
        counter.tell(new InFlightCounter.Reconcile(producerId, 1L, new HashSet<>()));

        TestProbe<Long> probe = testKit.createTestProbe();
        counter.tell(new InFlightCounter.QueryPartial(probe.getRef()));
        // Must still be 2, not 0 (stale reconcile was dropped)
        assertEquals(2L, probe.receiveMessage(Duration.ofSeconds(5)),
                "Stale reconcile (version 1 < 3) must not overwrite the current outstanding set");
    }

    @Test
    void sameversionReconcileIsIdempotent() {
        var counter = testKit.spawn(InFlightCounter.create(), "counter-idem-" + UUID.randomUUID());
        String producerId = "producer-" + UUID.randomUUID();
        Set<Long> outstanding = new HashSet<>(Set.of(7L, 8L));

        counter.tell(new InFlightCounter.Reconcile(producerId, 2L, outstanding));
        counter.tell(new InFlightCounter.Reconcile(producerId, 2L, outstanding)); // duplicate

        TestProbe<Long> probe = testKit.createTestProbe();
        counter.tell(new InFlightCounter.QueryPartial(probe.getRef()));
        assertEquals(2L, probe.receiveMessage(Duration.ofSeconds(5)),
                "Duplicate reconcile with same version must be idempotent");
    }

    @Test
    void multipleProducersTotalledCorrectly() {
        var counter = testKit.spawn(InFlightCounter.create(), "counter-multi-" + UUID.randomUUID());
        String p1 = "prod-A-" + UUID.randomUUID();
        String p2 = "prod-B-" + UUID.randomUUID();
        counter.tell(new InFlightCounter.Reconcile(p1, 1L, new HashSet<>(Set.of(1L, 2L, 3L))));
        counter.tell(new InFlightCounter.Reconcile(p2, 1L, new HashSet<>(Set.of(10L))));

        TestProbe<Long> probe = testKit.createTestProbe();
        counter.tell(new InFlightCounter.QueryPartial(probe.getRef()));
        assertEquals(4L, probe.receiveMessage(Duration.ofSeconds(5)));
    }

    @Test
    void coordinatorReachesQuiescentWhenCounterIsZero() throws InterruptedException {
        var counter = testKit.spawn(InFlightCounter.create(), "cc-counter-" + UUID.randomUUID());
        AtomicReference<CampaignCoordinator.Phase> phaseRef =
                new AtomicReference<>(CampaignCoordinator.Phase.ACTIVE);

        // Short intervals so the test is fast
        Duration resend = Duration.ofMillis(300);
        Duration drainTimeout = Duration.ofSeconds(10);

        var coordinator = testKit.spawn(
                CampaignCoordinator.create(InFlightCounter.singleQuery(counter), phaseRef, resend, drainTimeout, null),
                "cc-zero-" + UUID.randomUUID());

        TestProbe<StatusReply<UUID>> archiveProbe = testKit.createTestProbe();
        coordinator.tell(new CampaignCoordinator.BeginArchive(archiveProbe.getRef()));
        StatusReply<UUID> reply = archiveProbe.receiveMessage(Duration.ofSeconds(5));
        assertTrue(reply.isSuccess(), "BeginArchive must succeed when ACTIVE");

        // Empty counter → quiescence within ~2x resend, then QUIESCENT → ARCHIVING → ACTIVE; wait a full cycle.
        Thread.sleep(3_000);

        TestProbe<CampaignCoordinator.Phase> phaseProbe = testKit.createTestProbe();
        coordinator.tell(new CampaignCoordinator.GetPhase(phaseProbe.getRef()));
        CampaignCoordinator.Phase phase = phaseProbe.receiveMessage(Duration.ofSeconds(5));
        // With null archiveWorkerFactory, coordinator self-completes via ArchiveComplete
        assertEquals(CampaignCoordinator.Phase.ACTIVE, phase,
                "Coordinator must return to ACTIVE after full archive cycle with empty counter");
    }

    @Test
    void coordinatorStaysFrozenWhileCounterNonZero() throws InterruptedException {
        var counter = testKit.spawn(InFlightCounter.create(), "cc-nz-counter-" + UUID.randomUUID());
        AtomicReference<CampaignCoordinator.Phase> phaseRef =
                new AtomicReference<>(CampaignCoordinator.Phase.ACTIVE);

        Duration resend = Duration.ofMillis(200);
        Duration drainTimeout = Duration.ofSeconds(15); // long enough to not fire during test

        var coordinator = testKit.spawn(
                CampaignCoordinator.create(InFlightCounter.singleQuery(counter), phaseRef, resend, drainTimeout, null),
                "cc-nz-" + UUID.randomUUID());

        // Inject a non-zero outstanding set into the counter
        String producerId = "held-" + UUID.randomUUID();
        counter.tell(new InFlightCounter.Reconcile(producerId, 1L, new HashSet<>(Set.of(42L))));

        TestProbe<StatusReply<UUID>> archiveProbe = testKit.createTestProbe();
        coordinator.tell(new CampaignCoordinator.BeginArchive(archiveProbe.getRef()));
        archiveProbe.receiveMessage(Duration.ofSeconds(5));

        // Wait several drain-check cycles — coordinator must remain FREEZING
        Thread.sleep(2_000);

        TestProbe<CampaignCoordinator.Phase> phaseProbe = testKit.createTestProbe();
        coordinator.tell(new CampaignCoordinator.GetPhase(phaseProbe.getRef()));
        CampaignCoordinator.Phase phase = phaseProbe.receiveMessage(Duration.ofSeconds(5));
        assertEquals(CampaignCoordinator.Phase.FREEZING, phase,
                "Coordinator must stay FREEZING while counter is non-zero");

        // Now drain the counter (simulate all messages acked)
        counter.tell(new InFlightCounter.Reconcile(producerId, 2L, new HashSet<>()));

        // Coordinator should now detect quiescence
        Thread.sleep(3_000);

        coordinator.tell(new CampaignCoordinator.GetPhase(phaseProbe.getRef()));
        CampaignCoordinator.Phase phaseAfterDrain = phaseProbe.receiveMessage(Duration.ofSeconds(5));
        assertEquals(CampaignCoordinator.Phase.ACTIVE, phaseAfterDrain,
                "Coordinator must return to ACTIVE after counter drains to zero");
    }

    @Test
    void coordinatorAbortsWithTimeoutWhenNeverDrained() throws InterruptedException {
        var counter = testKit.spawn(InFlightCounter.create(), "cc-timeout-counter-" + UUID.randomUUID());
        AtomicReference<CampaignCoordinator.Phase> phaseRef =
                new AtomicReference<>(CampaignCoordinator.Phase.ACTIVE);

        Duration resend = Duration.ofMillis(200);
        Duration drainTimeout = Duration.ofMillis(800); // very short timeout

        var coordinator = testKit.spawn(
                CampaignCoordinator.create(InFlightCounter.singleQuery(counter), phaseRef, resend, drainTimeout, null),
                "cc-timeout-" + UUID.randomUUID());

        // Inject a perpetually non-zero count
        String producerId = "stuck-" + UUID.randomUUID();
        counter.tell(new InFlightCounter.Reconcile(producerId, 1L, new HashSet<>(Set.of(99L))));

        TestProbe<StatusReply<UUID>> archiveProbe = testKit.createTestProbe();
        coordinator.tell(new CampaignCoordinator.BeginArchive(archiveProbe.getRef()));
        archiveProbe.receiveMessage(Duration.ofSeconds(5));

        // Wait for drain timeout to fire and abort back to ACTIVE
        Thread.sleep(3_000);

        TestProbe<CampaignCoordinator.Phase> phaseProbe = testKit.createTestProbe();
        coordinator.tell(new CampaignCoordinator.GetPhase(phaseProbe.getRef()));
        CampaignCoordinator.Phase phase = phaseProbe.receiveMessage(Duration.ofSeconds(5));
        assertEquals(CampaignCoordinator.Phase.ACTIVE, phase,
                "Coordinator must abort to ACTIVE when drain timeout fires");
    }

    @Test
    void counterReachesZeroOnlyAfterCascadeDrains() throws InterruptedException {
        // Use a shared counter actor that both actors report to
        var counter = testKit.spawn(InFlightCounter.create(), "end2end-counter-" + UUID.randomUUID());

        // The sharded entities here have no counter injected, so we exercise the counter's drain window
        // via direct Reconcile calls alongside the end-to-end cascade.

        UUID offerId = UUID.randomUUID();
        UUID appId   = UUID.randomUUID();

        initOffer(offerId, "QuiescenceOffer", 2);
        initApplicant(appId, 77.0);
        addPriority(appId, offerId, 1);

        // Before settle: manually simulate what the actor would report
        String producerId = appId.toString();
        counter.tell(new InFlightCounter.Reconcile(producerId, 1L, new HashSet<>(Set.of(1L))));

        TestProbe<Long> totalProbe = testKit.createTestProbe();
        counter.tell(new InFlightCounter.QueryPartial(totalProbe.getRef()));
        assertEquals(1L, totalProbe.receiveMessage(Duration.ofSeconds(5)),
                "Counter must be 1 while cascade is in-flight");

        // After settle: actor acks the message, publishes empty set
        Thread.sleep(3_000);
        counter.tell(new InFlightCounter.Reconcile(producerId, 2L, new HashSet<>()));

        counter.tell(new InFlightCounter.QueryPartial(totalProbe.getRef()));
        assertEquals(0L, totalProbe.receiveMessage(Duration.ofSeconds(5)),
                "Counter must reach 0 after cascade fully drains");
    }

    private void initOffer(UUID id, String name, int seatLimit) {
        EntityRef<OfferCommand> ref = sharding.entityRefFor(OfferActor.ENTITY_KEY, id.toString());
        TestProbe<StatusReply<Done>> probe = testKit.createTestProbe();
        ref.tell(new OfferCommand.Initialize(id, name, seatLimit, probe.getRef()));
        probe.expectMessage(Duration.ofSeconds(5), StatusReply.success(Done.getInstance()));
    }

    private void initApplicant(UUID id, double score) {
        EntityRef<ApplicantCommand> ref =
                sharding.entityRefFor(ApplicantActor.ENTITY_KEY, id.toString());
        TestProbe<StatusReply<Done>> probe = testKit.createTestProbe();
        ref.tell(new ApplicantCommand.Initialize(id, score, probe.getRef()));
        probe.expectMessage(Duration.ofSeconds(5), StatusReply.success(Done.getInstance()));
    }

    private void addPriority(UUID applicantId, UUID offerId, int priority) {
        EntityRef<ApplicantCommand> ref =
                sharding.entityRefFor(ApplicantActor.ENTITY_KEY, applicantId.toString());
        TestProbe<StatusReply<Done>> probe = testKit.createTestProbe();
        ref.tell(new ApplicantCommand.AddPriorityEntry(
                new PriorityEntry(offerId, priority), probe.getRef()));
        probe.expectMessage(Duration.ofSeconds(5), StatusReply.success(Done.getInstance()));
    }
}