package org.example.api;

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

// HTTP contract tests for admin routes: JWT protection (401/403) and create (201) / not-found (404).
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class AdminRoutesTest {

    private ActorTestKit testKit;
    private ServerBinding binding;
    private String baseUrl;
    private HttpClient httpClient;

    @BeforeAll
    void setUp() throws Exception {
        testKit = ActorTestKit.create("AdminRoutesTest", TestClusterSetup.testConfig());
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
    void postApplicantWithoutTokenReturns401() throws Exception {
        assertEquals(401, post("/admin/applicants", null,
                "{\"username\":\"test\",\"examScore\":80.0}").statusCode());
    }

    @Test
    void postOfferWithoutTokenReturns401() throws Exception {
        assertEquals(401, post("/admin/offers", null,
                "{\"name\":\"TestOffer\",\"seatLimit\":5}").statusCode());
    }

    @Test
    void postApplicantWithApplicantRoleReturns403() throws Exception {
        String token = JwtUtil.issueToken(UUID.randomUUID(), Role.APPLICANT, "test-secret");
        assertEquals(403, post("/admin/applicants", token,
                "{\"username\":\"test\",\"examScore\":80.0}").statusCode());
    }

    @Test
    void postOfferWithApplicantRoleReturns403() throws Exception {
        String token = JwtUtil.issueToken(UUID.randomUUID(), Role.APPLICANT, "test-secret");
        assertEquals(403, post("/admin/offers", token,
                "{\"name\":\"TestOffer\",\"seatLimit\":5}").statusCode());
    }

    @Test
    void postApplicantWithAdminTokenReturns201() throws Exception {
        String token = JwtUtil.issueToken(UUID.randomUUID(), Role.ADMIN, "test-secret");
        var response = post("/admin/applicants", token,
                "{\"username\":\"Alice\",\"examScore\":90.0}");
        assertEquals(201, response.statusCode());

        var body = new ObjectMapper().readTree(response.body());
        assertNotNull(body.get("applicantId"),    "Response must include 'applicantId'");
        assertNotNull(body.get("activationToken"), "Response must include 'activationToken'");
    }

    @Test
    void postOfferWithAdminTokenReturns201AndEchoesMetadata() throws Exception {
        String token = JwtUtil.issueToken(UUID.randomUUID(), Role.ADMIN, "test-secret");
        var response = post("/admin/offers", token,
                "{\"name\":\"CompSci2026\",\"seatLimit\":10,\"university\":\"KPI\","
                        + "\"faculty\":\"FICT\",\"speciality\":\"Computer Science\",\"city\":\"Kyiv\"}");
        assertEquals(201, response.statusCode());

        var body = new ObjectMapper().readTree(response.body());
        assertNotNull(body.get("id"), "Response must include offer id");
        assertEquals("KPI", body.get("university").asText());
        assertEquals("FICT", body.get("faculty").asText());
        assertEquals("Computer Science", body.get("speciality").asText());
        assertEquals("Kyiv", body.get("city").asText());
    }

    private HttpResponse<String> post(String path, String bearerToken, String body) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .header("Content-Type", "application/json");
        if (bearerToken != null) b.header("Authorization", "Bearer " + bearerToken);
        return httpClient.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }
}