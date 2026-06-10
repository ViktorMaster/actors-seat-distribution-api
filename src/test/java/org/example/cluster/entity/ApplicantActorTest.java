package org.example.cluster.entity;

import org.apache.pekko.Done;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.testkit.typed.javadsl.TestProbe;
import org.apache.pekko.cluster.sharding.typed.javadsl.ClusterSharding;
import org.apache.pekko.cluster.sharding.typed.javadsl.EntityRef;
import org.apache.pekko.pattern.StatusReply;
import org.example.TestClusterSetup;
import org.example.cluster.reliability.CascadeKind;
import org.example.model.PriorityEntry;
import org.example.protocol.command.ApplicantCommand;
import org.example.protocol.command.OfferCommand;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

// Unit tests for ApplicantActor: priority ordering, displacement cascade, Unplaced on an exhausted list.
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ApplicantActorTest {

    private ActorTestKit testKit;
    private ClusterSharding sharding;

    @BeforeAll
    void setUp() {
        testKit = ActorTestKit.create("ApplicantActorTest", TestClusterSetup.testConfig());
        TestClusterSetup.joinCluster(testKit);
        TestClusterSetup.initSharding(testKit);
        sharding = ClusterSharding.get(testKit.system());
    }

    @AfterAll
    void tearDown() {
        testKit.shutdownTestKit();
    }

    @Test
    void priorityQueueOrderedAscendingByPriorityIndex() {
        UUID appId = UUID.randomUUID();
        EntityRef<ApplicantCommand> ref =
                sharding.entityRefFor(ApplicantActor.ENTITY_KEY, appId.toString());

        TestProbe<StatusReply<Done>> initProbe = testKit.createTestProbe();
        ref.tell(new ApplicantCommand.Initialize(appId, 80.0, initProbe.getRef()));
        initProbe.expectMessage(Duration.ofSeconds(5), StatusReply.success(Done.getInstance()));

        UUID offer1 = UUID.randomUUID();
        UUID offer2 = UUID.randomUUID();
        UUID offer3 = UUID.randomUUID();

        // Priorities are add-only in strict ascending order; the queue keeps lowest index (top priority) first.
        addPriority(ref, offer1, 1);
        addPriority(ref, offer2, 2);
        addPriority(ref, offer3, 3);

        List<PriorityEntry> priorities = priorities(ref);

        assertEquals(3, priorities.size());
        assertEquals(1, priorities.get(0).priorityIndex(), "Lowest index must be first");
        assertEquals(offer1, priorities.get(0).offerId());
        assertEquals(2, priorities.get(1).priorityIndex());
        assertEquals(offer2, priorities.get(1).offerId());
        assertEquals(3, priorities.get(2).priorityIndex());
        assertEquals(offer3, priorities.get(2).offerId());
    }

    @Test
    void displacedFromCurrentOfferFallsBackToNextPriority() throws InterruptedException {
        UUID appId  = UUID.randomUUID();
        UUID offer1 = UUID.randomUUID(); // priority 1 (will be displaced)
        UUID offer2 = UUID.randomUUID(); // priority 2 (fallback)

        // Initialise offer2 so ApplyForOffer routing succeeds after fallback
        EntityRef<OfferCommand> offerRef2 =
                sharding.entityRefFor(OfferActor.ENTITY_KEY, offer2.toString());
        TestProbe<StatusReply<Done>> offerInitProbe = testKit.createTestProbe();
        offerRef2.tell(new OfferCommand.Initialize(offer2, "FallbackOffer", 5, offerInitProbe.getRef()));
        offerInitProbe.expectMessage(Duration.ofSeconds(5), StatusReply.success(Done.getInstance()));

        EntityRef<ApplicantCommand> ref =
                sharding.entityRefFor(ApplicantActor.ENTITY_KEY, appId.toString());
        TestProbe<StatusReply<Done>> initProbe = testKit.createTestProbe();
        ref.tell(new ApplicantCommand.Initialize(appId, 75.0, initProbe.getRef()));
        initProbe.expectMessage(Duration.ofSeconds(5), StatusReply.success(Done.getInstance()));

        addPriority(ref, offer1, 1);
        addPriority(ref, offer2, 2);

        // Simulate displacement from offer1 (as OfferActor would deliver it reliably)
        ref.tell(new ApplicantCommand.DeliverCascade(offer1, 1L, CascadeKind.REMOVE_FROM_RATINGS, 0.0, 0));

        Thread.sleep(500);

        // Displacement moves the placement to offer2 but keeps both offers in the priority history.
        List<PriorityEntry> priorities = priorities(ref);

        assertEquals(2, priorities.size(), "displacement must retain the applicant's priority history");
        assertEquals(offer1, priorities.get(0).offerId(), "displaced offer1 must still be recorded");
        assertEquals(offer2, priorities.get(1).offerId(), "fallback offer2 must still be present");

        assertEquals(offer2, currentOffer(ref), "placement must fall back to offer2");
    }

    @Test
    void displacedWithNoPrioritiesBecomesUnplaced() throws InterruptedException {
        UUID appId  = UUID.randomUUID();
        UUID offer1 = UUID.randomUUID(); // sole priority

        EntityRef<ApplicantCommand> ref =
                sharding.entityRefFor(ApplicantActor.ENTITY_KEY, appId.toString());
        TestProbe<StatusReply<Done>> initProbe = testKit.createTestProbe();
        ref.tell(new ApplicantCommand.Initialize(appId, 65.0, initProbe.getRef()));
        initProbe.expectMessage(Duration.ofSeconds(5), StatusReply.success(Done.getInstance()));

        addPriority(ref, offer1, 1);

        // Displace from the only offer — no fallback exists
        ref.tell(new ApplicantCommand.DeliverCascade(offer1, 1L, CascadeKind.REMOVE_FROM_RATINGS, 0.0, 0));

        Thread.sleep(300);

        // Unplaced means no live placement — but the priority entry is still on record.
        List<PriorityEntry> priorities = priorities(ref);

        assertEquals(1, priorities.size(),
                "Applicant displaced from sole offer keeps the priority on record");
        assertEquals(offer1, priorities.get(0).offerId());
        assertNull(currentOffer(ref),
                "Applicant displaced from sole offer must be Unplaced (no live placement)");
    }

    @Test
    void displacementDoesNotRewardReapplicationAgainstAPriorityLimit() throws InterruptedException {
        // A per-applicant priority cap must count displaced offers; dropping entries would let re-adds exceed it.
        UUID appId  = UUID.randomUUID();
        UUID offer1 = UUID.randomUUID(); // priority 1 (displaced)
        UUID offer2 = UUID.randomUUID(); // priority 2 (fallback, then displaced)
        UUID offer3 = UUID.randomUUID(); // priority 3 (final fallback)

        EntityRef<ApplicantCommand> ref =
                sharding.entityRefFor(ApplicantActor.ENTITY_KEY, appId.toString());
        TestProbe<StatusReply<Done>> initProbe = testKit.createTestProbe();
        ref.tell(new ApplicantCommand.Initialize(appId, 70.0, initProbe.getRef()));
        initProbe.expectMessage(Duration.ofSeconds(5), StatusReply.success(Done.getInstance()));

        addPriority(ref, offer1, 1);
        addPriority(ref, offer2, 2);
        addPriority(ref, offer3, 3);

        // Displace from offer1 -> placement falls to offer2 (producer seqNr 1).
        ref.tell(new ApplicantCommand.DeliverCascade(offer1, 1L, CascadeKind.REMOVE_FROM_RATINGS, 0.0, 0));
        Thread.sleep(300);
        assertEquals(offer2, currentOffer(ref), "first displacement falls back to offer2");

        // Displace from offer2 -> placement falls strictly DOWN to offer3, never back up to offer1.
        ref.tell(new ApplicantCommand.DeliverCascade(offer2, 2L, CascadeKind.REMOVE_FROM_RATINGS, 0.0, 0));
        Thread.sleep(300);
        assertEquals(offer3, currentOffer(ref), "second displacement must advance to offer3, not re-pick offer1");

        // All three priorities are still on record after two displacements.
        List<PriorityEntry> priorities = priorities(ref);
        assertEquals(3, priorities.size(), "every applied-to offer stays in the priority history");
    }

    private void addPriority(EntityRef<ApplicantCommand> ref, UUID offerId, int priority) {
        TestProbe<StatusReply<Done>> probe = testKit.createTestProbe();
        ref.tell(new ApplicantCommand.AddPriorityEntry(
                new PriorityEntry(offerId, priority), probe.getRef()));
        probe.expectMessage(Duration.ofSeconds(5), StatusReply.success(Done.getInstance()));
    }

    // Current live placement (currentOfferId) via GetStatus, or null if Unplaced.
    private UUID currentOffer(EntityRef<ApplicantCommand> ref) {
        return status(ref).currentOfferId();
    }

    // Priority queue (ordered) via GetStatus.
    private List<PriorityEntry> priorities(EntityRef<ApplicantCommand> ref) {
        return status(ref).priorities();
    }

    private ApplicantCommand.Status status(EntityRef<ApplicantCommand> ref) {
        TestProbe<StatusReply<ApplicantCommand.Status>> probe = testKit.createTestProbe();
        ref.tell(new ApplicantCommand.GetStatus(probe.getRef()));
        StatusReply<ApplicantCommand.Status> reply = probe.receiveMessage(Duration.ofSeconds(5));
        assertTrue(reply.isSuccess(), "GetStatus must succeed for an initialized applicant");
        return reply.getValue();
    }
}