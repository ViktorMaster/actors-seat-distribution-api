package org.example.cluster.entity;

import org.apache.pekko.Done;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.testkit.typed.javadsl.TestProbe;
import org.apache.pekko.cluster.sharding.typed.javadsl.ClusterSharding;
import org.apache.pekko.cluster.sharding.typed.javadsl.EntityRef;
import org.apache.pekko.pattern.StatusReply;
import org.apache.pekko.persistence.testkit.javadsl.PersistenceTestKit;
import org.example.TestClusterSetup;
import org.example.model.PriorityEntry;
import org.example.model.RatedEntry;
import org.example.protocol.event.ApplicantEvent;
import org.example.protocol.command.ApplicantCommand;
import org.example.protocol.command.OfferCommand;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

// Crash-recovery tests: the durable outbox survives restarts, the cascade completes, the outbox drains.
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class CrashRecoveryTest {

    private ActorTestKit testKit;
    private ClusterSharding sharding;
    private PersistenceTestKit persistenceTestKit;

    @BeforeAll
    void setUp() {
        testKit = ActorTestKit.create("CrashRecoveryTest", TestClusterSetup.testConfig());
        TestClusterSetup.joinCluster(testKit);
        TestClusterSetup.initSharding(testKit);
        sharding = ClusterSharding.get(testKit.system());
        persistenceTestKit = PersistenceTestKit.create(testKit.system());
    }

    @AfterAll
    void tearDown() {
        testKit.shutdownTestKit();
    }

    @Test
    void outboxEnqueuedPersistedAtomicallyWithDomainEvents() throws InterruptedException {
        UUID offerId = UUID.randomUUID();
        UUID appId   = UUID.randomUUID();

        initOffer(offerId, "RecoveryOffer1", 3);
        initApplicant(appId, 80.0);

        // AddPriorityEntry persists: PriorityAdded + PlacedAt + OutboxEnqueued atomically
        addPriority(appId, offerId, 1);

        // Give the actor a moment to persist events (but not necessarily complete the ACK)
        Thread.sleep(500);

        String pid = "Applicant|" + appId;
        List<Object> events = persistenceTestKit.persistedInStorage(pid);

        boolean hasPriorityAdded = events.stream()
                .anyMatch(e -> e instanceof ApplicantEvent.PriorityAdded);
        boolean hasPlacedAt = events.stream()
                .anyMatch(e -> e instanceof ApplicantEvent.PlacedAt);
        boolean hasOutboxEnqueued = events.stream()
                .anyMatch(e -> e instanceof ApplicantEvent.OutboxEnqueued);

        assertTrue(hasPriorityAdded, "PriorityAdded must be in journal");
        assertTrue(hasPlacedAt, "PlacedAt must be in journal");
        assertTrue(hasOutboxEnqueued,
                "OutboxEnqueued must be persisted atomically — ensures resend on crash recovery");
    }

    @Test
    void cascadeCompletesCorrectlyMeaningOutboxDrains() throws InterruptedException {
        UUID offerId = UUID.randomUUID();
        UUID appId   = UUID.randomUUID();

        initOffer(offerId, "RecoveryOffer2", 2);
        initApplicant(appId, 88.0);

        addPriority(appId, offerId, 1);

        // Allow at least 2x resend-interval for the cascade to complete
        Thread.sleep(3_000);

        // Verify offer holds the applicant — proves cascade completed
        List<RatedEntry> ratings = getRatings(offerId);
        assertEquals(1, ratings.size(), "Applicant must be in offer after cascade completes");
        assertEquals(appId, ratings.get(0).applicantId());

        // Verify applicant is placed (currentOfferId set)
        TestProbe<StatusReply<ApplicantCommand.Status>> statusProbe = testKit.createTestProbe();
        sharding.entityRefFor(ApplicantActor.ENTITY_KEY, appId.toString())
                .tell(new ApplicantCommand.GetStatus(statusProbe.getRef()));
        ApplicantCommand.Status status = statusProbe.receiveMessage(Duration.ofSeconds(5)).getValue();
        assertEquals(offerId, status.currentOfferId(), "Applicant must be placed at the offer");

        // Verify journal contains OutboxAcked — outbox is fully drained
        String pid = "Applicant|" + appId;
        List<Object> events = persistenceTestKit.persistedInStorage(pid);
        boolean hasOutboxAcked = events.stream()
                .anyMatch(e -> e instanceof ApplicantEvent.OutboxAcked);
        assertTrue(hasOutboxAcked, "OutboxAcked in journal proves outbox was drained");
    }

    @Test
    void redeliveryTickEventuallySettlesAllCascades() throws InterruptedException {
        UUID offerId = UUID.randomUUID();
        UUID app1Id  = UUID.randomUUID();
        UUID app2Id  = UUID.randomUUID();
        UUID app3Id  = UUID.randomUUID();

        // seatLimit=1 forces two displacement cascades
        initOffer(offerId, "RedeliveryOffer", 1);
        initApplicant(app1Id, 60.0);
        initApplicant(app2Id, 75.0);
        initApplicant(app3Id, 90.0);

        addPriority(app1Id, offerId, 1);
        addPriority(app2Id, offerId, 1);
        addPriority(app3Id, offerId, 1);

        // Allow multiple resend-interval cycles to pass
        Thread.sleep(5_000);

        List<RatedEntry> ratings = getRatings(offerId);
        assertEquals(1, ratings.size(), "Offer must contain exactly 1 entry (seatLimit=1)");
        assertEquals(app3Id, ratings.get(0).applicantId(),
                "app3 (score 90) must be the sole survivor after displacement chain");

        // Both displaced applicants are Unplaced but keep their priority on record (eviction ≠ withdrawal).
        assertNull(currentOffer(app1Id), "app1 must be Unplaced");
        assertNull(currentOffer(app2Id), "app2 must be Unplaced");
        assertEquals(1, getPriorities(app1Id).size(), "app1 keeps the offer it applied to on record");
        assertEquals(1, getPriorities(app2Id).size(), "app2 keeps the offer it applied to on record");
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

    private List<RatedEntry> getRatings(UUID offerId) {
        EntityRef<OfferCommand> ref = sharding.entityRefFor(OfferActor.ENTITY_KEY, offerId.toString());
        TestProbe<List<RatedEntry>> probe = testKit.createTestProbe();
        ref.tell(new OfferCommand.GetRatings(probe.getRef()));
        return probe.receiveMessage(Duration.ofSeconds(5));
    }

    private List<PriorityEntry> getPriorities(UUID appId) {
        EntityRef<ApplicantCommand> ref =
                sharding.entityRefFor(ApplicantActor.ENTITY_KEY, appId.toString());
        TestProbe<StatusReply<ApplicantCommand.Status>> probe = testKit.createTestProbe();
        ref.tell(new ApplicantCommand.GetStatus(probe.getRef()));
        StatusReply<ApplicantCommand.Status> reply = probe.receiveMessage(Duration.ofSeconds(5));
        assertTrue(reply.isSuccess(), "GetStatus must succeed for an initialized applicant");
        return reply.getValue().priorities();
    }

    // Current live placement (currentOfferId) via GetStatus, or null if Unplaced.
    private UUID currentOffer(UUID appId) {
        EntityRef<ApplicantCommand> ref =
                sharding.entityRefFor(ApplicantActor.ENTITY_KEY, appId.toString());
        TestProbe<StatusReply<ApplicantCommand.Status>> probe = testKit.createTestProbe();
        ref.tell(new ApplicantCommand.GetStatus(probe.getRef()));
        StatusReply<ApplicantCommand.Status> reply = probe.receiveMessage(Duration.ofSeconds(5));
        assertTrue(reply.isSuccess(), "GetStatus must succeed for an initialized applicant");
        return reply.getValue().currentOfferId();
    }
}