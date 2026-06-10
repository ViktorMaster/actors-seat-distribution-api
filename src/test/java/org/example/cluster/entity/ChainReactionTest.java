package org.example.cluster.entity;

import org.apache.pekko.Done;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.testkit.typed.javadsl.TestProbe;
import org.apache.pekko.cluster.sharding.typed.javadsl.ClusterSharding;
import org.apache.pekko.cluster.sharding.typed.javadsl.EntityRef;
import org.apache.pekko.pattern.StatusReply;
import org.example.TestClusterSetup;
import org.example.model.PriorityEntry;
import org.example.model.RatedEntry;
import org.example.protocol.command.ApplicantCommand;
import org.example.protocol.command.OfferCommand;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

// Integration test: 3 applicants, 1 offer (seatLimit=2) — the weakest is auto-evicted and ends Unplaced.
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ChainReactionTest {

    private ActorTestKit testKit;
    private ClusterSharding sharding;

    @BeforeAll
    void setUp() {
        testKit = ActorTestKit.create("ChainReactionTest", TestClusterSetup.testConfig());
        TestClusterSetup.joinCluster(testKit);
        TestClusterSetup.initSharding(testKit);
        sharding = ClusterSharding.get(testKit.system());
    }

    @AfterAll
    void tearDown() {
        testKit.shutdownTestKit();
    }

    @Test
    void lowestScoreApplicantDisplacedOfferHoldsTopTwo() throws InterruptedException {
        UUID offerId = UUID.randomUUID();
        UUID app1Id  = UUID.randomUUID(); // score 90 — stays
        UUID app2Id  = UUID.randomUUID(); // score 80 — stays
        UUID app3Id  = UUID.randomUUID(); // score 70 — displaced and Unplaced

        // Initialise offer (seatLimit = 2)
        EntityRef<OfferCommand> offerRef =
                sharding.entityRefFor(OfferActor.ENTITY_KEY, offerId.toString());
        TestProbe<StatusReply<Done>> offerInitProbe = testKit.createTestProbe();
        offerRef.tell(new OfferCommand.Initialize(offerId, "TestOffer", 2, offerInitProbe.getRef()));
        offerInitProbe.expectMessage(Duration.ofSeconds(5), StatusReply.success(Done.getInstance()));

        initApplicant(app1Id, "Alice",   90.0);
        initApplicant(app2Id, "Bob",     80.0);
        initApplicant(app3Id, "Charlie", 70.0);

        // Each applicant adds the offer as their sole priority — triggers ApplyForOffer
        addPriority(app1Id, offerId, 1);
        addPriority(app2Id, offerId, 1);
        addPriority(app3Id, offerId, 1); // triggers eviction chain

        // Chain-reaction messages are fire-and-forget; give them time to settle
        Thread.sleep(2_000);

        // Offer must contain exactly the top-2 scorers
        TestProbe<List<RatedEntry>> ratingsProbe = testKit.createTestProbe();
        offerRef.tell(new OfferCommand.GetRatings(ratingsProbe.getRef()));
        List<RatedEntry> ratings = ratingsProbe.receiveMessage(Duration.ofSeconds(5));

        assertEquals(2, ratings.size(), "Offer must hold exactly seatLimit entries");
        assertTrue(ratings.stream().anyMatch(e -> e.applicantId().equals(app1Id)), "Alice (90) must be rated");
        assertTrue(ratings.stream().anyMatch(e -> e.applicantId().equals(app2Id)), "Bob (80) must be rated");
        assertFalse(ratings.stream().anyMatch(e -> e.applicantId().equals(app3Id)), "Charlie (70) must be evicted");

        // app3 had no fallback → Unplaced, but its priority entry stays on record (add-only history).
        EntityRef<ApplicantCommand> app3Ref =
                sharding.entityRefFor(ApplicantActor.ENTITY_KEY, app3Id.toString());
        TestProbe<StatusReply<ApplicantCommand.Status>> statusProbe = testKit.createTestProbe();
        app3Ref.tell(new ApplicantCommand.GetStatus(statusProbe.getRef()));
        StatusReply<ApplicantCommand.Status> status = statusProbe.receiveMessage(Duration.ofSeconds(5));
        assertTrue(status.isSuccess());

        List<PriorityEntry> priorities = status.getValue().priorities();
        assertEquals(1, priorities.size(),
                "Displaced applicant keeps the offer on record even with no fallback");
        assertEquals(offerId, priorities.get(0).offerId());
        assertNull(status.getValue().currentOfferId(),
                "Displaced applicant with no fallback must be Unplaced (no live placement)");
    }

    private void initApplicant(UUID id, String username, double score) {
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