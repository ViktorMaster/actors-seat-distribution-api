package org.example.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.pekko.Done;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.testkit.typed.javadsl.TestProbe;
import org.apache.pekko.cluster.sharding.typed.javadsl.ClusterSharding;
import org.apache.pekko.cluster.sharding.typed.javadsl.EntityRef;
import org.apache.pekko.http.javadsl.Http;
import org.apache.pekko.http.javadsl.ServerBinding;
import org.apache.pekko.pattern.StatusReply;
import org.example.TestClusterSetup;
import org.example.TestServices;
import org.example.cluster.entity.OfferActor;
import org.example.cluster.reliability.CascadeKind;
import org.example.auth.JwtUtil;
import org.example.model.RatedEntry;
import org.example.model.Role;
import org.example.model.User;
import org.example.protocol.command.OfferCommand;
import org.junit.jupiter.api.*;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

// Offer listing/detail tests: public access, paginated envelope, filtering, ratings with rank + username.
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class OfferEndpointTest {

    private ActorTestKit testKit;
    private ServerBinding binding;
    private String baseUrl;
    private HttpClient httpClient;
    private TestServices services;
    private ClusterSharding sharding;
    private String adminToken;

    @BeforeAll
    void setUp() throws Exception {
        testKit = ActorTestKit.create("OfferEndpointTest", TestClusterSetup.testConfig());
        TestClusterSetup.joinCluster(testKit);
        TestClusterSetup.initSharding(testKit);
        sharding = ClusterSharding.get(testKit.system());

        services = new TestServices();
        Routes routes = new Routes(testKit.system(), services.authService,
                services.userRepository, services.offerRegistry);
        binding = Http.get(testKit.system())
                .newServerAt("127.0.0.1", 0)
                .bind(routes.route())
                .toCompletableFuture()
                .get(10, TimeUnit.SECONDS);
        baseUrl = "http://127.0.0.1:" + binding.localAddress().getPort();
        httpClient = HttpClient.newBuilder().build();

        adminToken = JwtUtil.issueToken(UUID.randomUUID(), Role.ADMIN, "test-secret");
    }

    @AfterAll
    void tearDown() throws Exception {
        binding.unbind().toCompletableFuture().get(5, TimeUnit.SECONDS);
        testKit.shutdownTestKit();
    }

    @Test
    void listOffersIsPublicAndReturnsPagedEnvelope() throws Exception {
        // No token: GET /offers is public.
        var resp = get("/offers", null);
        assertEquals(200, resp.statusCode());
        JsonNode body = new ObjectMapper().readTree(resp.body());
        assertTrue(body.get("items").isArray(), "Response must have an items array");
        assertTrue(body.has("page"), "envelope must have page");
        assertTrue(body.has("size"), "envelope must have size");
        assertTrue(body.has("total"), "envelope must have total");
    }

    @Test
    void listOffersReturnsSummaryWithoutActorContact() throws Exception {
        // Insert two offers into the registry only — do NOT initialise their actors.
        UUID id1 = UUID.randomUUID();
        UUID id2 = UUID.randomUUID();
        services.offerRegistry.insert(id1, "CompSci2026", 10, "KPI", "FICT", "Computer Science", "Kyiv");
        services.offerRegistry.insert(id2, "Law2026", 5, "KNU", "Law Faculty", "Law", "Kyiv");

        var resp = get("/offers?size=100", null);
        assertEquals(200, resp.statusCode());
        JsonNode items = new ObjectMapper().readTree(resp.body()).get("items");

        Set<String> returnedIds = new HashSet<>();
        for (JsonNode offer : items) {
            returnedIds.add(offer.get("id").asText());
            assertNotNull(offer.get("name"), "Summary must have name");
            assertNotNull(offer.get("seatLimit"), "Summary must have seatLimit");
            assertTrue(offer.has("university"), "Summary must expose university");
            assertTrue(offer.has("city"), "Summary must expose city");
            assertFalse(offer.has("ratings"),
                    "Summary must NOT include ratings (that would require actor contact)");
        }
        assertTrue(returnedIds.contains(id1.toString()), "id1 must be present in list");
        assertTrue(returnedIds.contains(id2.toString()), "id2 must be present in list");
    }

    @Test
    void listOffersFiltersByMetadata() throws Exception {
        UUID lvivId = UUID.randomUUID();
        services.offerRegistry.insert(lvivId, "Physics-Lviv", 8, "LNU", "Physics", "Physics", "Lviv");

        var resp = get("/offers?city=lviv&size=100", null);
        assertEquals(200, resp.statusCode());
        JsonNode items = new ObjectMapper().readTree(resp.body()).get("items");
        for (JsonNode offer : items) {
            assertEquals("Lviv", offer.get("city").asText(),
                    "city=lviv filter must only return Lviv offers");
        }
        // and our specific Lviv offer must be among them
        boolean found = false;
        for (JsonNode offer : items) found |= offer.get("id").asText().equals(lvivId.toString());
        assertTrue(found, "Filtered Lviv offer must be present");
    }

    @Test
    void listOffersPaginationBoundsItems() throws Exception {
        // Insert three offers sharing a unique university so the filter isolates them.
        String uni = "PaginationTestUni-" + UUID.randomUUID();
        for (int i = 0; i < 3; i++) {
            services.offerRegistry.insert(UUID.randomUUID(), "Prog" + i, 5, uni, "F", "S", "City");
        }
        var resp = get("/offers?university=" + uni + "&page=0&size=2", null);
        assertEquals(200, resp.statusCode());
        JsonNode body = new ObjectMapper().readTree(resp.body());
        assertEquals(2, body.get("items").size(), "page size 2 must cap items at 2");
        assertEquals(3, body.get("total").asLong(), "total must reflect all matching rows");
        assertEquals(2, body.get("size").asInt());
        assertEquals(0, body.get("page").asInt());
    }

    @Test
    void getOfferDetailIsPublicWithMetadataAndRatingsArray() throws Exception {
        UUID offerId = UUID.randomUUID();
        services.offerRegistry.insert(offerId, "Medicine2026", 3, "NMU", "General Medicine", "Medicine", "Kyiv");
        initOfferActor(offerId, "Medicine2026", 3);

        var resp = get("/offers/" + offerId, null); // public — no token
        assertEquals(200, resp.statusCode());
        JsonNode body = new ObjectMapper().readTree(resp.body());
        assertEquals(offerId.toString(), body.get("id").asText());
        assertEquals("Medicine2026", body.get("name").asText());
        assertEquals(3, body.get("seatLimit").asInt());
        assertEquals("NMU", body.get("university").asText());
        assertEquals("Medicine", body.get("speciality").asText());
        assertTrue(body.get("ratings").isArray(), "Must have ratings array");
    }

    @Test
    void getOfferDetailRatingsCarryRankAndUsername() throws Exception {
        UUID offerId = UUID.randomUUID();
        services.offerRegistry.insert(offerId, "EnrichOffer", 5, "U", "F", "S", "C");
        EntityRef<OfferCommand> ref = initOfferActor(offerId, "EnrichOffer", 5);

        // Two applicants with known usernames + scores; higher score must rank first.
        UUID highId = UUID.randomUUID();
        UUID lowId = UUID.randomUUID();
        services.userRepository.insert(new User(highId, "top_student", "h", Role.APPLICANT, true, null));
        services.userRepository.insert(new User(lowId, "second_student", "h", Role.APPLICANT, true, null));
        ref.tell(new OfferCommand.DeliverCascade(highId, 0L, CascadeKind.APPLY_FOR_OFFER, 195.0, 0));
        ref.tell(new OfferCommand.DeliverCascade(lowId, 0L, CascadeKind.APPLY_FOR_OFFER, 180.0, 0));
        awaitRatingCount(ref, 2);

        var resp = get("/offers/" + offerId, null);
        assertEquals(200, resp.statusCode());
        JsonNode ratings = new ObjectMapper().readTree(resp.body()).get("ratings");
        assertEquals(2, ratings.size());
        assertEquals(1, ratings.get(0).get("rank").asInt(), "first entry is rank 1");
        assertEquals("top_student", ratings.get(0).get("username").asText(), "highest score first");
        assertEquals(195.0, ratings.get(0).get("examScore").asDouble());
        assertEquals(2, ratings.get(1).get("rank").asInt());
        assertEquals("second_student", ratings.get(1).get("username").asText());
    }

    @Test
    void getOfferDetailNotFoundForUnknownId() throws Exception {
        assertEquals(404, get("/offers/" + UUID.randomUUID(), null).statusCode());
    }

    @Test
    void removedRatingsSubpathReturns404() throws Exception {
        UUID offerId = UUID.randomUUID();
        services.offerRegistry.insert(offerId, "Chemistry2026", 4, "U", "F", "S", "C");
        assertEquals(404, get("/offers/" + offerId + "/ratings", null).statusCode());
    }

    @Test
    void removedAdminGetOfferReturns404() throws Exception {
        UUID offerId = UUID.randomUUID();
        services.offerRegistry.insert(offerId, "Biology2026", 6, "U", "F", "S", "C");
        assertEquals(404, get("/admin/offers/" + offerId, adminToken).statusCode());
    }

    private EntityRef<OfferCommand> initOfferActor(UUID offerId, String name, int seatLimit) {
        EntityRef<OfferCommand> ref = sharding.entityRefFor(OfferActor.ENTITY_KEY, offerId.toString());
        TestProbe<StatusReply<Done>> probe = testKit.createTestProbe();
        ref.tell(new OfferCommand.Initialize(offerId, name, seatLimit, probe.getRef()));
        probe.expectMessage(Duration.ofSeconds(5), StatusReply.success(Done.getInstance()));
        return ref;
    }

    private void awaitRatingCount(EntityRef<OfferCommand> ref, int expected) {
        long deadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < deadline) {
            TestProbe<List<RatedEntry>> probe = testKit.createTestProbe();
            ref.tell(new OfferCommand.GetRatings(probe.getRef()));
            List<RatedEntry> ratings = new ArrayList<>(probe.receiveMessage(Duration.ofSeconds(2)));
            if (ratings.size() >= expected) return;
        }
        fail("Offer did not reach " + expected + " rated entries within timeout");
    }

    private HttpResponse<String> get(String path, String bearerToken) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .GET();
        if (bearerToken != null) b.header("Authorization", "Bearer " + bearerToken);
        return httpClient.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }
}