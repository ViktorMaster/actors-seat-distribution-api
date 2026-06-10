package org.example.auth;

import com.auth0.jwt.JWT;
import com.auth0.jwt.JWTVerifier;
import com.auth0.jwt.algorithms.Algorithm;
import com.auth0.jwt.interfaces.DecodedJWT;
import org.example.model.Role;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

public final class JwtUtil {

    private static final String CLAIM_ROLE = "role";

    private JwtUtil() {}

    public static String issueToken(UUID userId, Role role, String secret) {
        return JWT.create()
                .withSubject(userId.toString())
                .withClaim(CLAIM_ROLE, role.name())
                .withIssuedAt(Instant.now())
                .withExpiresAt(Instant.now().plus(24, ChronoUnit.HOURS))
                .sign(Algorithm.HMAC256(secret));
    }

    public static DecodedJWT verify(String token, String secret) {
        JWTVerifier verifier = JWT.require(Algorithm.HMAC256(secret)).build();
        return verifier.verify(token);
    }

    public static UUID extractUserId(DecodedJWT jwt) {
        return UUID.fromString(jwt.getSubject());
    }

    public static Role extractRole(DecodedJWT jwt) {
        return Role.valueOf(jwt.getClaim(CLAIM_ROLE).asString());
    }
}