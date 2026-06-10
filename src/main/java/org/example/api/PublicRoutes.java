package org.example.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.pekko.http.javadsl.marshallers.jackson.Jackson;
import org.apache.pekko.http.javadsl.model.StatusCodes;
import org.apache.pekko.http.javadsl.server.Route;
import org.example.auth.AuthDirectives;
import org.example.auth.AuthService;
import org.example.auth.JwtUtil;
import org.example.api.dto.ActivateRequest;
import org.example.api.dto.LoginRequest;
import org.example.api.dto.LoginResponse;

public class PublicRoutes extends AuthDirectives {

    private final AuthService authService;
    private final String jwtSecret;
    private final ObjectMapper mapper;

    public PublicRoutes(AuthService authService, String jwtSecret, ObjectMapper mapper) {
        this.authService = authService;
        this.jwtSecret = jwtSecret;
        this.mapper = mapper;
    }

    public Route routes() {
        return pathPrefix("auth", () ->
            concat(
                path("login", () ->
                    post(() ->
                        entity(Jackson.unmarshaller(mapper, LoginRequest.class), this::handleLogin)
                    )
                ),
                path("activate", () ->
                    post(() ->
                        entity(Jackson.unmarshaller(mapper, ActivateRequest.class), this::handleActivate)
                    )
                )
            )
        );
    }

    private Route handleLogin(LoginRequest req) {
        try {
            AuthService.LoginResult result = authService.login(req.username(), req.password());
            String token = JwtUtil.issueToken(result.applicantId(), result.role(), jwtSecret);
            return completeOK(new LoginResponse(token), Jackson.marshaller(mapper));
        } catch (IllegalArgumentException e) {
            return jsonError(StatusCodes.UNAUTHORIZED, "Invalid credentials");
        }
    }

    private Route handleActivate(ActivateRequest req) {
        try {
            authService.activate(req.username(), req.activationToken(), req.password());
            return complete(StatusCodes.OK);
        } catch (IllegalStateException e) {
            return jsonError(StatusCodes.CONFLICT, e.getMessage());
        } catch (IllegalArgumentException e) {
            return jsonError(StatusCodes.UNPROCESSABLE_CONTENT, e.getMessage());
        }
    }
}