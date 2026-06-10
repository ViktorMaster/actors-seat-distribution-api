package org.example.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.http.javadsl.Http;
import org.apache.pekko.http.javadsl.ServerBinding;
import org.example.TestClusterSetup;
import org.example.TestServices;
import org.example.auth.AuthService;
import org.example.auth.JwtUtil;
import org.example.model.Role;
import org.junit.jupiter.api.*;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

// HTTP contract tests for auth routes: login issues a JWT, activation sets credentials, re-activation 409.
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class AuthRoutesTest {

    private ActorTestKit testKit;
    private ServerBinding binding;
    private String baseUrl;
    private HttpClient httpClient;
    private TestServices services;

    @BeforeAll
    void setUp() throws Exception {
        testKit = ActorTestKit.create("AuthRoutesTest", TestClusterSetup.testConfig());
        TestClusterSetup.joinCluster(testKit);
        TestClusterSetup.initSharding(testKit);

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
    }

    @AfterAll
    void tearDown() throws Exception {
        binding.unbind().toCompletableFuture().get(5, TimeUnit.SECONDS);
        testKit.shutdownTestKit();
    }

    @Test
    void loginIssuesValidJwtWithCorrectClaims() throws Exception {
        AuthService.RegisterResult reg = services.authService.register("LoginUser", 80.0, Role.APPLICANT);
        String password = "TestPass123!";
        assertEquals(200, activate("LoginUser", reg.activationToken(), password));

        var loginResp = post("/auth/login",
                String.format("{\"username\":\"LoginUser\",\"password\":\"%s\"}", password));
        assertEquals(200, loginResp.statusCode(), "Login must return 200");

        String token = new ObjectMapper().readTree(loginResp.body()).get("token").asText();
        assertNotNull(token,         "Response must contain 'token' field");
        assertFalse(token.isBlank(), "Token must not be blank");

        var decoded = JwtUtil.verify(token, "test-secret");
        assertEquals(reg.applicantId(), JwtUtil.extractUserId(decoded), "JWT subject must be applicant id");
        assertEquals(Role.APPLICANT,    JwtUtil.extractRole(decoded),   "JWT role must be APPLICANT");
    }

    @Test
    void activationSetsCredentials() throws Exception {
        AuthService.RegisterResult reg = services.authService.register("ActivateUser", 75.0, Role.APPLICANT);
        String password = "SecurePass1!";
        assertEquals(200, activate("ActivateUser", reg.activationToken(), password));

        var loginResp = post("/auth/login",
                String.format("{\"username\":\"ActivateUser\",\"password\":\"%s\"}", password));
        assertEquals(200, loginResp.statusCode(), "Login after activation must succeed");
    }

    @Test
    void secondActivationAttemptReturns409() throws Exception {
        AuthService.RegisterResult reg = services.authService.register("DoubleActivate", 70.0, Role.APPLICANT);
        assertEquals(200, activate("DoubleActivate", reg.activationToken(), "Pass1!"));
        assertEquals(409, activate("DoubleActivate", reg.activationToken(), "Pass1!"),
                "Second activation must return 409 Conflict");
    }

    @Test
    void loginWithWrongPasswordReturns401() throws Exception {
        AuthService.RegisterResult reg = services.authService.register("BadPassUser", 85.0, Role.APPLICANT);
        activate("BadPassUser", reg.activationToken(), "CorrectPass1!");

        var response = post("/auth/login",
                "{\"username\":\"BadPassUser\",\"password\":\"WrongPass\"}");
        assertEquals(401, response.statusCode());
    }

    @Test
    void loginWithUnknownUsernameReturns401() throws Exception {
        var response = post("/auth/login",
                "{\"username\":\"no-such-user\",\"password\":\"anything\"}");
        assertEquals(401, response.statusCode());
    }

    private int activate(String username, String activationToken, String password) throws Exception {
        String body = String.format(
                "{\"username\":\"%s\",\"activationToken\":\"%s\",\"password\":\"%s\"}",
                username, activationToken, password);
        return post("/auth/activate", body).statusCode();
    }

    private HttpResponse<String> post(String path, String body) throws Exception {
        return httpClient.send(
                HttpRequest.newBuilder()
                        .uri(URI.create(baseUrl + path))
                        .POST(HttpRequest.BodyPublishers.ofString(body))
                        .header("Content-Type", "application/json")
                        .build(),
                HttpResponse.BodyHandlers.ofString());
    }
}