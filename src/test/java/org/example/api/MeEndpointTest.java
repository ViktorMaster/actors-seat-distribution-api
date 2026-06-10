package org.example.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.http.javadsl.Http;
import org.apache.pekko.http.javadsl.ServerBinding;
import org.example.TestClusterSetup;
import org.example.TestServices;
import org.example.auth.JwtUtil;
import org.example.model.Role;
import org.junit.jupiter.api.*;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

// Tests /me: priorities enriched with offer name + seat limit; the redundant GET /me/priorities is gone.
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class MeEndpointTest {

    private ActorTestKit testKit;
    private ServerBinding binding;
    private String baseUrl;
    private HttpClient httpClient;
    private final ObjectMapper json = new ObjectMapper();

    @BeforeAll
    void setUp() throws Exception {
        testKit = ActorTestKit.create("MeEndpointTest", TestClusterSetup.testConfig());
        TestClusterSetup.joinCluster(testKit);
        TestClusterSetup.initSharding(testKit);

        TestServices services = new TestServices();
        Routes routes = new Routes(testKit.system(), services.authService,
                services.userRepository, services.offerRegistry);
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

    @Test
    void getMeReturnsPrioritiesEnrichedWithOfferNameAndSeatLimit() throws Exception {
        String adminToken = JwtUtil.issueToken(UUID.randomUUID(), Role.ADMIN, "test-secret");

        // Register an offer (with metadata) and capture its id.
        var offerResp = post("/admin/offers", adminToken,
                "{\"name\":\"CompSci2026\",\"seatLimit\":7,\"university\":\"KPI\","
                        + "\"faculty\":\"FICT\",\"speciality\":\"Computer Science\",\"city\":\"Kyiv\"}");
        assertEquals(201, offerResp.statusCode());
        UUID offerId = UUID.fromString(json.readTree(offerResp.body()).get("id").asText());

        // Register an applicant; this also initializes the actor and inserts the users row.
        String username = "me-test-" + UUID.randomUUID();
        var appResp = post("/admin/applicants", adminToken,
                "{\"username\":\"" + username + "\",\"examScore\":88.0}");
        assertEquals(201, appResp.statusCode());
        UUID applicantId = UUID.fromString(json.readTree(appResp.body()).get("applicantId").asText());

        String applicantToken = JwtUtil.issueToken(applicantId, Role.APPLICANT, "test-secret");

        // Add the offer to the applicant's priority list.
        var addResp = post("/me/priorities", applicantToken,
                "{\"offerId\":\"" + offerId + "\",\"priorityIndex\":1}");
        assertEquals(200, addResp.statusCode());

        // GET /me must echo the priority enriched with offer name + seat limit.
        var meResp = get("/me", applicantToken);
        assertEquals(200, meResp.statusCode());
        JsonNode body = json.readTree(meResp.body());
        assertEquals(username, body.get("username").asText());
        assertEquals(88.0, body.get("examScore").asDouble());

        JsonNode priorities = body.get("priorities");
        assertEquals(1, priorities.size(), "exactly one priority was added");
        JsonNode p = priorities.get(0);
        assertEquals(offerId.toString(), p.get("offerId").asText());
        assertEquals("CompSci2026", p.get("offerName").asText(), "priority must carry the offer name");
        assertEquals(7, p.get("seatLimit").asInt(), "priority must carry the offer seat limit");
        assertEquals(1, p.get("priorityIndex").asInt());
    }

    @Test
    void removedGetPrioritiesIsNoLongerAvailable() throws Exception {
        String token = JwtUtil.issueToken(UUID.randomUUID(), Role.APPLICANT, "test-secret");
        int status = get("/me/priorities", token).statusCode();
        // The route now only accepts POST; GET no longer resolves (404 no-route / 405 method-not-allowed).
        assertTrue(status == 404 || status == 405,
                "GET /me/priorities must be gone, got " + status);
    }

    private HttpResponse<String> post(String path, String bearerToken, String body) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .header("Content-Type", "application/json");
        if (bearerToken != null) b.header("Authorization", "Bearer " + bearerToken);
        return httpClient.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String path, String bearerToken) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .GET();
        if (bearerToken != null) b.header("Authorization", "Bearer " + bearerToken);
        return httpClient.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }
}