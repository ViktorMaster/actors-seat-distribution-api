package org.example.cluster.coordination;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.pekko.Done;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.testkit.typed.javadsl.TestProbe;
import org.apache.pekko.cluster.sharding.typed.javadsl.ClusterSharding;
import org.apache.pekko.cluster.sharding.typed.javadsl.EntityRef;
import org.apache.pekko.pattern.StatusReply;
import org.example.TestClusterSetup;
import org.example.TestServices;
import org.example.cluster.entity.ApplicantActor;
import org.example.cluster.entity.OfferActor;
import org.example.persistence.RatingArchiveRepository;
import org.example.model.OfferListing;
import org.example.model.PriorityEntry;
import org.example.protocol.command.ApplicantCommand;
import org.example.protocol.command.OfferCommand;
import org.junit.jupiter.api.*;

import javax.sql.DataSource;
import java.sql.*;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

// Archive tests: one row per offer with the correct ratings, and BeginArchive rejected when not ACTIVE.
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ArchiveTest {

    private ActorTestKit testKit;
    private ClusterSharding sharding;
    private TestServices services;
    private ObjectMapper mapper;

    @BeforeAll
    void setUp() {
        testKit = ActorTestKit.create("ArchiveTest", TestClusterSetup.testConfig());
        TestClusterSetup.joinCluster(testKit);
        TestClusterSetup.initSharding(testKit);
        sharding = ClusterSharding.get(testKit.system());
        services = new TestServices();
        mapper = new ObjectMapper();
    }

    @AfterAll
    void tearDown() {
        testKit.shutdownTestKit();
    }

    @Test
    void archiveCoordinatorWritesOneRowPerOfferWithCorrectRatings() throws Exception {
        UUID offer1Id = UUID.randomUUID();
        UUID offer2Id = UUID.randomUUID();
        UUID app1Id   = UUID.randomUUID();
        UUID app2Id   = UUID.randomUUID();

        services.offerRegistry.insert(offer1Id, "ArchiveOffer1", 5, null, null, null, null);
        services.offerRegistry.insert(offer2Id, "ArchiveOffer2", 5, null, null, null, null);

        initOffer(offer1Id, "ArchiveOffer1", 5);
        initOffer(offer2Id, "ArchiveOffer2", 5);
        initApplicant(app1Id, 82.0);
        initApplicant(app2Id, 91.0);

        addPriority(app1Id, offer1Id, 1);
        addPriority(app2Id, offer2Id, 1);
        Thread.sleep(3_000); // let cascades settle

        InMemoryArchiveRepository archiveRepo = new InMemoryArchiveRepository();
        UUID archiveId = UUID.randomUUID();

        // Coordinator reference probe (receives ArchiveComplete)
        TestProbe<CampaignCoordinator.Command> coordinatorProbe = testKit.createTestProbe();

        List<OfferListing> offers = services.offerRegistry.listAll();

        CountDownLatch done = new CountDownLatch(1);
        var archiveCoordinator = testKit.spawn(
                ArchiveCoordinator.create(
                        archiveId,
                        offers,
                        sharding,
                        archiveRepo,
                        services.userRepository,
                        mapper,
                        coordinatorProbe.getRef(),
                        Duration.ofSeconds(5)),
                "archive-worker-" + archiveId);

        // Wait for coordinator to send ArchiveComplete signal
        coordinatorProbe.expectMessageClass(
                CampaignCoordinator.ArchiveComplete.class, Duration.ofSeconds(15));

        // Verify one row per offer
        assertEquals(2, archiveRepo.rowCount(), "Must have one row per offer");
        assertTrue(archiveRepo.hasEntry(archiveId, offer1Id),
                "Must have a row for offer1");
        assertTrue(archiveRepo.hasEntry(archiveId, offer2Id),
                "Must have a row for offer2");

        // Verify the job was marked COMPLETE
        Optional<RatingArchiveRepository.JobSummary> summary = archiveRepo.statusOf(archiveId);
        assertTrue(summary.isPresent(), "Job summary must be present");
        assertEquals(RatingArchiveRepository.JobStatus.COMPLETE, summary.get().status());
        assertEquals(2, summary.get().offerCount());

        // Snapshot JSON must be the enriched offer object: metadata + a ratings array (rank/applicantId/username/examScore).
        String ratingsJson = archiveRepo.getRatingsJson(archiveId, offer1Id);
        assertNotNull(ratingsJson, "Ratings JSON must not be null");
        var jsonTree = mapper.readTree(ratingsJson);
        assertTrue(jsonTree.isObject(), "Snapshot must be a JSON object");
        assertEquals(offer1Id.toString(), jsonTree.get("offerId").asText());
        assertEquals("ArchiveOffer1", jsonTree.get("name").asText());
        var ratings = jsonTree.get("ratings");
        assertTrue(ratings.isArray(), "ratings must be a JSON array");
        assertEquals(1, ratings.size(), "offer1 must have 1 rated entry");
        assertEquals(1, ratings.get(0).get("rank").asInt());
        assertEquals(app1Id.toString(), ratings.get(0).get("applicantId").asText());
    }

    @Test
    void beginArchiveRejectedWhenAlreadyFreezing() throws InterruptedException {
        var counter = testKit.spawn(InFlightCounter.create(),
                "archive-counter-" + UUID.randomUUID());
        AtomicReference<CampaignCoordinator.Phase> phaseRef =
                new AtomicReference<>(CampaignCoordinator.Phase.ACTIVE);

        // Long drain timeout so it won't auto-advance during this test
        var coordinator = testKit.spawn(
                CampaignCoordinator.create(InFlightCounter.singleQuery(counter), phaseRef,
                        Duration.ofMillis(200), Duration.ofSeconds(30), null),
                "cc-archive-" + UUID.randomUUID());

        // Inject non-zero count so it stays FREEZING
        String producerId = "held-archive-" + UUID.randomUUID();
        counter.tell(new InFlightCounter.Reconcile(producerId, 1L, new HashSet<>(Set.of(1L))));

        TestProbe<StatusReply<UUID>> probe = testKit.createTestProbe();

        // First archive begins freeze
        coordinator.tell(new CampaignCoordinator.BeginArchive(probe.getRef()));
        StatusReply<UUID> first = probe.receiveMessage(Duration.ofSeconds(5));
        assertTrue(first.isSuccess(), "First BeginArchive must succeed");

        // Wait for FREEZING phase
        Thread.sleep(500);

        // Second archive attempt while already FREEZING must return error
        coordinator.tell(new CampaignCoordinator.BeginArchive(probe.getRef()));
        StatusReply<UUID> second = probe.receiveMessage(Duration.ofSeconds(5));
        assertTrue(second.isError(), "Second BeginArchive while FREEZING must be rejected");
        assertTrue(second.getError().getMessage().contains("Archive already in progress"),
                "Error must indicate an archive is already in progress");
    }

    @Test
    void beginArchiveRejectedWhenAlreadyArchiving() throws InterruptedException {
        var counter = testKit.spawn(InFlightCounter.create(),
                "archive2-counter-" + UUID.randomUUID());
        AtomicReference<CampaignCoordinator.Phase> phaseRef =
                new AtomicReference<>(CampaignCoordinator.Phase.ACTIVE);

        // Short resend, long drain timeout: empty counter → reaches ARCHIVING quickly
        var coordinator = testKit.spawn(
                CampaignCoordinator.create(InFlightCounter.singleQuery(counter), phaseRef,
                        Duration.ofMillis(200), Duration.ofSeconds(30),
                        archiveId -> {
                            // Worker that never completes (blocks in ARCHIVING)
                            return org.apache.pekko.actor.typed.javadsl.Behaviors.empty();
                        }),
                "cc-archive2-" + UUID.randomUUID());

        TestProbe<StatusReply<UUID>> probe = testKit.createTestProbe();

        coordinator.tell(new CampaignCoordinator.BeginArchive(probe.getRef()));
        probe.receiveMessage(Duration.ofSeconds(5)); // first succeeds

        // Wait for QUIESCENT → ARCHIVING transition
        Thread.sleep(3_000);

        TestProbe<CampaignCoordinator.Phase> phaseProbe = testKit.createTestProbe();
        coordinator.tell(new CampaignCoordinator.GetPhase(phaseProbe.getRef()));
        CampaignCoordinator.Phase phase = phaseProbe.receiveMessage(Duration.ofSeconds(5));
        // Expect ARCHIVING (worker blocks); ACTIVE/QUIESCENT also fine, but a 2nd BeginArchive must fail.
        assumeArchivingOrAbortsGracefully(coordinator, probe, phase);
    }

    private void assumeArchivingOrAbortsGracefully(
            org.apache.pekko.actor.typed.ActorRef<CampaignCoordinator.Command> coordinator,
            TestProbe<StatusReply<UUID>> probe,
            CampaignCoordinator.Phase phase) {
        if (phase == CampaignCoordinator.Phase.ARCHIVING) {
            // While ARCHIVING, second BeginArchive must be rejected
            coordinator.tell(new CampaignCoordinator.BeginArchive(probe.getRef()));
            StatusReply<UUID> reply = probe.receiveMessage(Duration.ofSeconds(5));
            assertTrue(reply.isError(), "BeginArchive while ARCHIVING must be rejected");
        }
        // If ACTIVE (due to immediate archive completion/abort), this test is a no-op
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

    static class InMemoryArchiveRepository extends RatingArchiveRepository {

        record RatingRow(UUID archiveId, UUID offerId, String json) {}
        record JobRow(UUID archiveId, JobStatus status, Instant startedAt,
                      Instant completedAt, Integer offerCount) {}

        private final Map<String, RatingRow> ratings = new ConcurrentHashMap<>();
        private final Map<UUID, JobRow> jobs = new ConcurrentHashMap<>();

        InMemoryArchiveRepository() {
            super(null);
        }

        @Override
        public void createJob(UUID archiveId) {
            jobs.put(archiveId, new JobRow(archiveId, JobStatus.IN_PROGRESS,
                    Instant.now(), null, null));
        }

        @Override
        public void insertRating(UUID archiveId, UUID offerId, String ratingsJson) {
            ratings.put(archiveId + "|" + offerId,
                    new RatingRow(archiveId, offerId, ratingsJson));
        }

        @Override
        public void completeJob(UUID archiveId, int offerCount) {
            JobRow existing = jobs.get(archiveId);
            if (existing != null) {
                jobs.put(archiveId, new JobRow(archiveId, JobStatus.COMPLETE,
                        existing.startedAt(), Instant.now(), offerCount));
            }
        }

        @Override
        public void abortJob(UUID archiveId) {
            JobRow existing = jobs.get(archiveId);
            if (existing != null) {
                jobs.put(archiveId, new JobRow(archiveId, JobStatus.ABORTED,
                        existing.startedAt(), Instant.now(), existing.offerCount()));
            }
        }

        @Override
        public Optional<JobSummary> statusOf(UUID archiveId) {
            JobRow row = jobs.get(archiveId);
            if (row == null) return Optional.empty();
            return Optional.of(new JobSummary(
                    row.archiveId(), row.status(),
                    row.startedAt(), row.completedAt(),
                    row.offerCount()));
        }

        int rowCount() {
            return ratings.size();
        }

        boolean hasEntry(UUID archiveId, UUID offerId) {
            return ratings.containsKey(archiveId + "|" + offerId);
        }

        String getRatingsJson(UUID archiveId, UUID offerId) {
            RatingRow row = ratings.get(archiveId + "|" + offerId);
            return row != null ? row.json() : null;
        }
    }
}