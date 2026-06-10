package org.example.cluster.entity;

import org.apache.pekko.Done;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.testkit.typed.javadsl.TestProbe;
import org.apache.pekko.cluster.sharding.typed.javadsl.ClusterSharding;
import org.apache.pekko.cluster.sharding.typed.javadsl.EntityRef;
import org.apache.pekko.pattern.StatusReply;
import org.apache.pekko.persistence.testkit.javadsl.PersistenceTestKit;
import org.example.TestClusterSetup;
import org.example.cluster.reliability.CascadeKind;
import org.example.model.PriorityEntry;
import org.example.model.RatedEntry;
import org.example.protocol.event.ApplicantEvent;
import org.example.protocol.event.OfferEvent;
import org.example.protocol.command.ApplicantCommand;
import org.example.protocol.command.OfferCommand;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

// Reliable-delivery tests: duplicate DeliverCascade is ack-only, enqueue+ack are journaled, final state correct.
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ReliableDeliveryTest {

    private ActorTestKit testKit;
    private ClusterSharding sharding;
    private PersistenceTestKit persistenceTestKit;

    @BeforeAll
    void setUp() {
        testKit = ActorTestKit.create("ReliableDeliveryTest", TestClusterSetup.testConfig());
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
    void duplicateCascadeDeliveryDoesNotCorruptState() throws InterruptedException {
        UUID offerId  = UUID.randomUUID();
        UUID app1Id   = UUID.randomUUID();  // score 90 — stays
        UUID app2Id   = UUID.randomUUID();  // score 70 — will be evicted when stronger arrives

        initOffer(offerId, "DupTest", 1);
        initApplicant(app1Id, 70.0);
        initApplicant(app2Id, 90.0);

        // app1 (score 70) applies first and gets placed
        addPriority(app1Id, offerId, 1);
        Thread.sleep(2_000); // let cascade settle

        // app2 (score 90) applies — evicts app1 via OutboxEnqueued/RedeliverTick
        addPriority(app2Id, offerId, 1);
        Thread.sleep(2_000); // let eviction chain settle

        // Verify offer holds only app2 now
        List<RatedEntry> ratings = getRatings(offerId);
        assertEquals(1, ratings.size(), "Offer must hold exactly one applicant (seatLimit=1)");
        assertEquals(app2Id, ratings.get(0).applicantId(), "app2 (score 90) must be the sole rated entry");

        // Replay app2's already-processed ApplyForOffer (seqNr 1) — must be silently acked, no state change.
        EntityRef<OfferCommand> offerRef =
                sharding.entityRefFor(OfferActor.ENTITY_KEY, offerId.toString());
        offerRef.tell(new OfferCommand.DeliverCascade(app2Id, 1L, CascadeKind.APPLY_FOR_OFFER, 90.0, 1));
        Thread.sleep(1_000); // give actor time to process

        // Offer state must not have changed
        List<RatedEntry> ratingsAfterDup = getRatings(offerId);
        assertEquals(1, ratingsAfterDup.size(), "Duplicate delivery must not add a second entry");
        assertEquals(app2Id, ratingsAfterDup.get(0).applicantId());
    }

    @Test
    void cascadeEnqueueAndAckArePersistedInJournal() throws InterruptedException {
        UUID offerId = UUID.randomUUID();
        UUID appId   = UUID.randomUUID();

        initOffer(offerId, "JournalProof", 2);
        initApplicant(appId, 75.0);

        addPriority(appId, offerId, 1);
        Thread.sleep(3_000); // wait for full settle (enqueue → deliver → ack)

        String applicantPid = "Applicant|" + appId;
        List<Object> appEvents = persistenceTestKit.persistedInStorage(applicantPid);

        boolean hasOutboxEnqueued = appEvents.stream()
                .anyMatch(e -> e instanceof ApplicantEvent.OutboxEnqueued);
        boolean hasOutboxAcked = appEvents.stream()
                .anyMatch(e -> e instanceof ApplicantEvent.OutboxAcked);

        assertTrue(hasOutboxEnqueued,
                "ApplicantActor journal must contain OutboxEnqueued (proves durable send)");
        assertTrue(hasOutboxAcked,
                "ApplicantActor journal must contain OutboxAcked (proves delivery confirmed)");

        // Also verify OfferActor journal recorded the cascade receipt
        String offerPid = "Offer|" + offerId;
        List<Object> offerEvents = persistenceTestKit.persistedInStorage(offerPid);
        boolean hasOfferCascadeProcessed = offerEvents.stream()
                .anyMatch(e -> e instanceof OfferEvent.CascadeProcessed);
        assertTrue(hasOfferCascadeProcessed,
                "OfferActor journal must contain CascadeProcessed (proves consumer dedup watermark saved)");
    }

    @Test
    void cascadeEventuallyReachesCorrectFinalState() throws InterruptedException {
        UUID offerId = UUID.randomUUID();
        UUID app1Id  = UUID.randomUUID(); // score 85 — stays
        UUID app2Id  = UUID.randomUUID(); // score 60 — evicted
        UUID app3Id  = UUID.randomUUID(); // score 95 — stays, triggers eviction

        initOffer(offerId, "FinalState", 2);
        initApplicant(app1Id, 85.0);
        initApplicant(app2Id, 60.0);
        initApplicant(app3Id, 95.0);

        addPriority(app1Id, offerId, 1);
        addPriority(app2Id, offerId, 1);
        // Both are placed (seatLimit=2). Now app3 arrives and evicts app2.
        addPriority(app3Id, offerId, 1);

        // Allow resend-interval (1s) to fire twice for redelivery to settle
        Thread.sleep(3_000);

        List<RatedEntry> ratings = getRatings(offerId);
        assertEquals(2, ratings.size(), "Offer must hold exactly seatLimit=2 entries");

        boolean hasApp1 = ratings.stream().anyMatch(e -> e.applicantId().equals(app1Id));
        boolean hasApp3 = ratings.stream().anyMatch(e -> e.applicantId().equals(app3Id));
        boolean hasApp2 = ratings.stream().anyMatch(e -> e.applicantId().equals(app2Id));

        assertTrue(hasApp1, "app1 (score 85) must remain in offer");
        assertTrue(hasApp3, "app3 (score 95) must be in offer");
        assertFalse(hasApp2, "app2 (score 60) must have been evicted");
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
}