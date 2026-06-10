package org.example.api;

import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.http.javadsl.Http;
import org.apache.pekko.http.javadsl.ServerBinding;
import org.example.TestClusterSetup;
import org.example.TestServices;
import org.example.cluster.coordination.CampaignCoordinator;
import org.example.cluster.coordination.CampaignCoordinator.Phase;
import org.example.auth.AuthService;
import org.example.auth.JwtUtil;
import org.example.model.Role;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

// Freeze rejection — mutation routes return 423 while phase ≠ ACTIVE; read routes remain open.
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class FreezeRejectionTest {

    private ActorTestKit testKit;
    private HttpClient httpClient;
    private TestServices services;
    private String adminToken;
    private String applicantToken;

    // Mutable phase ref shared with the routes under test.
    private final AtomicReference<Phase> phaseRef = new AtomicReference<>(Phase.ACTIVE);

    private ServerBinding binding;
    private String baseUrl;

    @BeforeAll
    void setUp() throws Exception {
        testKit = ActorTestKit.create("FreezeRejectionTest", TestClusterSetup.testConfig());
        TestClusterSetup.joinCluster(testKit);
        TestClusterSetup.initSharding(testKit);

        services = new TestServices();
        adminToken = JwtUtil.issueToken(UUID.randomUUID(), Role.ADMIN, "test-secret");
        applicantToken = JwtUtil.issueToken(UUID.randomUUID(), Role.APPLICANT, "test-secret");

        // Seed an offer so GET /offers returns 200 (registry has data)
        services.offerRegistry.insert(UUID.randomUUID(), "FreezeOffer", 5, null, null, null, null);

        // Use the production Routes constructor with the custom phaseRef
        Routes routes = new Routes(
                testKit.system(),
                services.authService,
                services.userRepository,
                services.offerRegistry,
                phaseRef,
                null,   // coordinatorRef — archive endpoint returns 503; other routes unaffected
                null);  // archiveRepository — archive status returns 404; other routes unaffected

        binding = Http.get(testKit.system())
                .newServerAt("127.0.0.1", 0)
                .bind(routes.route())
                .toCompletableFuture()
                .get(10, TimeUnit.SECONDS);
        baseUrl = "http://127.0.0.1:" + binding.localAddress().getPort();
        httpClient = HttpClient.newBuilder().build();
    }

    @AfterAll
    void tearDown() throws Exception {
        binding.unbind().toCompletableFuture().get(5, TimeUnit.SECONDS);
        testKit.shutdownTestKit();
    }

    @ParameterizedTest
    @EnumSource(value = Phase.class, names = {"FREEZING", "QUIESCENT", "ARCHIVING"})
    void postApplicantReturns423WhenNotActive(Phase phase) throws Exception {
        phaseRef.set(phase);
        try {
            int status = post("/admin/applicants", adminToken,
                    "{\"username\":\"freeze-app-" + UUID.randomUUID() + "\",\"examScore\":75.0}");
            assertEquals(423, status, "POST /admin/applicants must return 423 in phase " + phase);
        } finally {
            phaseRef.set(Phase.ACTIVE);
        }
    }

    @ParameterizedTest
    @EnumSource(value = Phase.class, names = {"FREEZING", "QUIESCENT", "ARCHIVING"})
    void postOfferReturns423WhenNotActive(Phase phase) throws Exception {
        phaseRef.set(phase);
        try {
            int status = post("/admin/offers", adminToken,
                    "{\"name\":\"FrozenOffer-" + UUID.randomUUID() + "\",\"seatLimit\":3}");
            assertEquals(423, status, "POST /admin/offers must return 423 in phase " + phase);
        } finally {
            phaseRef.set(Phase.ACTIVE);
        }
    }

    @ParameterizedTest
    @EnumSource(value = Phase.class, names = {"FREEZING", "QUIESCENT", "ARCHIVING"})
    void postPriorityReturns423WhenNotActive(Phase phase) throws Exception {
        phaseRef.set(phase);
        try {
            UUID offerId = UUID.randomUUID();
            services.offerRegistry.insert(offerId, "PriorityOffer", 5, null, null, null, null);
            int status = post("/me/priorities", applicantToken,
                    "{\"offerId\":\"" + offerId + "\",\"priorityIndex\":1}");
            assertEquals(423, status, "POST /me/priorities must return 423 in phase " + phase);
        } finally {
            phaseRef.set(Phase.ACTIVE);
        }
    }

    @ParameterizedTest
    @EnumSource(value = Phase.class, names = {"FREEZING", "QUIESCENT", "ARCHIVING"})
    void getOffersSucceedsWhenFrozen(Phase phase) throws Exception {
        phaseRef.set(phase);
        try {
            int status = get("/offers", applicantToken);
            assertEquals(200, status, "GET /offers must return 200 in phase " + phase);
        } finally {
            phaseRef.set(Phase.ACTIVE);
        }
    }

    @ParameterizedTest
    @EnumSource(value = Phase.class, names = {"FREEZING", "QUIESCENT", "ARCHIVING"})
    void getAdminApplicantRemainOpenWhenFrozen(Phase phase) throws Exception {
        phaseRef.set(phase);
        try {
            // Unknown ID → 404, not 423 — proves route is open (not blocked by phase check)
            int status = get("/admin/applicants/" + UUID.randomUUID(), adminToken);
            assertEquals(404, status,
                    "GET /admin/applicants/{id} must remain open (404) in phase " + phase);
        } finally {
            phaseRef.set(Phase.ACTIVE);
        }
    }

    @Test
    void mutationSucceedsWhenActive() throws Exception {
        phaseRef.set(Phase.ACTIVE);
        int status = post("/admin/applicants", adminToken,
                "{\"username\":\"active-" + UUID.randomUUID() + "\",\"examScore\":82.0}");
        assertEquals(201, status, "POST /admin/applicants must return 201 when ACTIVE");
    }

    private int post(String path, String bearerToken, String body) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .header("Content-Type", "application/json");
        if (bearerToken != null) b.header("Authorization", "Bearer " + bearerToken);
        return httpClient.send(b.build(), HttpResponse.BodyHandlers.ofString()).statusCode();
    }

    private int get(String path, String bearerToken) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .GET();
        if (bearerToken != null) b.header("Authorization", "Bearer " + bearerToken);
        return httpClient.send(b.build(), HttpResponse.BodyHandlers.ofString()).statusCode();
    }
}