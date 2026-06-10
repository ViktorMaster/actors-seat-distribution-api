package org.example.cluster.entity;

import org.apache.pekko.Done;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.testkit.typed.javadsl.TestProbe;
import org.apache.pekko.cluster.sharding.typed.javadsl.ClusterSharding;
import org.apache.pekko.cluster.sharding.typed.javadsl.EntityRef;
import org.apache.pekko.japi.Pair;
import org.apache.pekko.pattern.StatusReply;
import org.apache.pekko.persistence.testkit.SnapshotMeta;
import org.apache.pekko.persistence.testkit.javadsl.SnapshotTestKit;
import org.example.TestClusterSetup;
import org.example.cluster.reliability.CascadeKind;
import org.example.model.RatedEntry;
import org.example.protocol.command.OfferCommand;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

// Unit tests for OfferActor: eviction boundary and snapshot scheduling.
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class OfferActorTest {

    private ActorTestKit testKit;
    private ClusterSharding sharding;
    private SnapshotTestKit snapshotTestKit;

    @BeforeAll
    void setUp() {
        testKit = ActorTestKit.create("OfferActorTest", TestClusterSetup.testConfig());
        TestClusterSetup.joinCluster(testKit);
        TestClusterSetup.initSharding(testKit);
        sharding = ClusterSharding.get(testKit.system());
        snapshotTestKit = SnapshotTestKit.create(testKit.system());
    }

    @AfterAll
    void tearDown() {
        testKit.shutdownTestKit();
    }

    @Test
    void ratedListNeverExceedsSeatLimit() throws InterruptedException {
        UUID offerId = UUID.randomUUID();
        EntityRef<OfferCommand> offerRef =
                sharding.entityRefFor(OfferActor.ENTITY_KEY, offerId.toString());

        TestProbe<StatusReply<Done>> initProbe = testKit.createTestProbe();
        offerRef.tell(new OfferCommand.Initialize(offerId, "LimitTest", 2, initProbe.getRef()));
        initProbe.expectMessage(Duration.ofSeconds(5), StatusReply.success(Done.getInstance()));

        UUID highId = UUID.randomUUID();
        UUID midId  = UUID.randomUUID();
        UUID lowId  = UUID.randomUUID();

        // Three distinct applicant producers each deliver one ApplyForOffer (seqNr 1, per-producer).
        offerRef.tell(new OfferCommand.DeliverCascade(highId, 1L, CascadeKind.APPLY_FOR_OFFER, 90.0, 1));
        offerRef.tell(new OfferCommand.DeliverCascade(midId,  1L, CascadeKind.APPLY_FOR_OFFER, 80.0, 1));
        offerRef.tell(new OfferCommand.DeliverCascade(lowId,  1L, CascadeKind.APPLY_FOR_OFFER, 70.0, 1));

        Thread.sleep(500);

        TestProbe<List<RatedEntry>> ratingsProbe = testKit.createTestProbe();
        offerRef.tell(new OfferCommand.GetRatings(ratingsProbe.getRef()));
        List<RatedEntry> ratings = ratingsProbe.receiveMessage(Duration.ofSeconds(5));

        assertEquals(2, ratings.size(), "Rated list must never exceed seatLimit");
        assertTrue(ratings.stream().anyMatch(e -> e.applicantId().equals(highId)));
        assertTrue(ratings.stream().anyMatch(e -> e.applicantId().equals(midId)));
        assertFalse(ratings.stream().anyMatch(e -> e.applicantId().equals(lowId)),
                "Lowest-score applicant must be evicted");
    }

    @Test
    void correctApplicantEvictedWhenStrongerArrives() throws InterruptedException {
        UUID offerId = UUID.randomUUID();
        EntityRef<OfferCommand> offerRef =
                sharding.entityRefFor(OfferActor.ENTITY_KEY, offerId.toString());

        TestProbe<StatusReply<Done>> initProbe = testKit.createTestProbe();
        offerRef.tell(new OfferCommand.Initialize(offerId, "EvictionTest", 1, initProbe.getRef()));
        initProbe.expectMessage(Duration.ofSeconds(5), StatusReply.success(Done.getInstance()));

        UUID weakId   = UUID.randomUUID();
        UUID strongId = UUID.randomUUID();

        offerRef.tell(new OfferCommand.DeliverCascade(weakId,   1L, CascadeKind.APPLY_FOR_OFFER, 60.0, 1));
        offerRef.tell(new OfferCommand.DeliverCascade(strongId, 1L, CascadeKind.APPLY_FOR_OFFER, 95.0, 1));

        Thread.sleep(500);

        TestProbe<List<RatedEntry>> ratingsProbe = testKit.createTestProbe();
        offerRef.tell(new OfferCommand.GetRatings(ratingsProbe.getRef()));
        List<RatedEntry> ratings = ratingsProbe.receiveMessage(Duration.ofSeconds(5));

        assertEquals(1, ratings.size());
        assertEquals(strongId, ratings.get(0).applicantId(),
                "Higher-scoring applicant must survive eviction");
    }

    @Test
    void snapshotTakenAfter50Events() throws InterruptedException {
        UUID offerId = UUID.randomUUID();
        String persistenceId = "Offer|" + offerId;
        EntityRef<OfferCommand> offerRef =
                sharding.entityRefFor(OfferActor.ENTITY_KEY, offerId.toString());

        // Initialize (event #1); seatLimit=100 prevents evictions so each ApplyForOffer = 1 event
        TestProbe<StatusReply<Done>> initProbe = testKit.createTestProbe();
        offerRef.tell(new OfferCommand.Initialize(offerId, "SnapTest", 100, initProbe.getRef()));
        initProbe.expectMessage(Duration.ofSeconds(5), StatusReply.success(Done.getInstance()));

        // 49 deliveries × (ApplicantRated + CascadeProcessed) — well past the snapshot-every-50 threshold.
        for (int i = 0; i < 49; i++) {
            offerRef.tell(new OfferCommand.DeliverCascade(
                    UUID.randomUUID(), 1L, CascadeKind.APPLY_FOR_OFFER, 50.0 + i, 1));
        }

        // Sync point: GetRatings response confirms all 49 ApplyForOffer messages processed
        TestProbe<List<RatedEntry>> syncProbe = testKit.createTestProbe();
        offerRef.tell(new OfferCommand.GetRatings(syncProbe.getRef()));
        syncProbe.receiveMessage(Duration.ofSeconds(10));

        // Give the persistence layer a moment to flush the async snapshot
        Thread.sleep(1_000);

        List<Pair<SnapshotMeta, Object>> snapshots =
                snapshotTestKit.persistedInStorage(persistenceId);
        assertFalse(snapshots.isEmpty(),
                "OfferActor must persist a snapshot after every 50 events (retentionCriteria)");
        assertInstanceOf(OfferActor.State.class, snapshots.get(0).second(),
                "Snapshot payload must be OfferActor.State");
    }
}