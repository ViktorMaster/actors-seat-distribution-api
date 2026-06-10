package org.example.auth;

import com.auth0.jwt.exceptions.JWTVerificationException;
import com.auth0.jwt.interfaces.DecodedJWT;
import org.apache.pekko.http.javadsl.model.ContentTypes;
import org.apache.pekko.http.javadsl.model.HttpResponse;
import org.apache.pekko.http.javadsl.model.StatusCode;
import org.apache.pekko.http.javadsl.model.StatusCodes;
import org.apache.pekko.http.javadsl.server.AllDirectives;
import org.apache.pekko.http.javadsl.server.Route;
import org.example.model.Role;

import java.util.UUID;
import java.util.function.Function;
import java.util.function.Supplier;

public class AuthDirectives extends AllDirectives {

    // Extracts and validates the Bearer JWT; replies 401 if missing, malformed, or invalid/expired.
    public Route authenticated(String jwtSecret, Function<DecodedJWT, Route> inner) {
        return optionalHeaderValueByName("Authorization", optHeader -> {
            if (optHeader.isEmpty()) {
                return complete(HttpResponse.create()
                        .withStatus(StatusCodes.UNAUTHORIZED)
                        .withEntity(ContentTypes.APPLICATION_JSON,
                                "{\"error\":\"Missing Authorization header\"}"));
            }
            String authHeader = optHeader.get();
            if (!authHeader.startsWith("Bearer ")) {
                return complete(HttpResponse.create()
                        .withStatus(StatusCodes.UNAUTHORIZED)
                        .withEntity(ContentTypes.APPLICATION_JSON,
                                "{\"error\":\"Bearer token required\"}"));
            }
            try {
                DecodedJWT decoded = JwtUtil.verify(authHeader.substring(7), jwtSecret);
                return inner.apply(decoded);
            } catch (JWTVerificationException e) {
                return complete(HttpResponse.create()
                        .withStatus(StatusCodes.UNAUTHORIZED)
                        .withEntity(ContentTypes.APPLICATION_JSON,
                                "{\"error\":\"Invalid or expired token\"}"));
            }
        });
    }

    // Rejects with 403 if the JWT's role claim does not match required.
    public Route requireRole(DecodedJWT jwt, Role required, Supplier<Route> inner) {
        if (JwtUtil.extractRole(jwt) == required) {
            return inner.get();
        }
        return complete(HttpResponse.create()
                .withStatus(StatusCodes.FORBIDDEN)
                .withEntity(ContentTypes.APPLICATION_JSON,
                        "{\"error\":\"Insufficient permissions\"}"));
    }

    // Completes with a JSON {"error":"..."} body and the given status code.
    public Route jsonError(StatusCode status, String message) {
        return complete(HttpResponse.create()
                .withStatus(status)
                .withEntity(ContentTypes.APPLICATION_JSON,
                        "{\"error\":\"" + message.replace("\"", "\\\"") + "\"}"));
    }

    // Parses a path segment as a UUID, replying 400 with a JSON error if it is malformed.
    public Route withUuid(String idStr, Function<UUID, Route> inner) {
        try {
            return inner.apply(UUID.fromString(idStr));
        } catch (IllegalArgumentException e) {
            return jsonError(StatusCodes.BAD_REQUEST, "Invalid UUID: " + idStr);
        }
    }
}