package org.example.auth;

import org.example.persistence.UserRepository;
import org.example.model.Role;
import org.example.model.User;

import java.util.UUID;

public class AuthService {

    private final UserRepository users;

    public AuthService(UserRepository users) {
        this.users = users;
    }

    public record RegisterResult(UUID applicantId, String activationToken) {}
    public record LoginResult(UUID applicantId, Role role) {}

    // Inserts a user row; throws DuplicateUsernameException on username collision.
    public RegisterResult register(String username, double examScore, Role role) {
        UUID applicantId = UUID.randomUUID();
        String activationToken = UUID.randomUUID().toString();
        users.insert(new User(applicantId, username, null, role, false, activationToken));
        return new RegisterResult(applicantId, activationToken);
    }

    // Activates an account: validates the token, hashes the password, persists.
    public void activate(String username, String token, String plaintextPassword) {
        User user = users.findByUsername(username)
                .orElseThrow(() -> new IllegalArgumentException("Invalid credentials"));
        if (user.activated()) {
            throw new IllegalStateException("Account already activated");
        }
        if (!token.equals(user.activationToken())) {
            throw new IllegalArgumentException("Invalid activation token");
        }
        users.markActivated(user.applicantId(), PasswordUtil.hash(plaintextPassword));
    }

    // Authenticates by username + password; throws on bad credentials or an unactivated account.
    public LoginResult login(String username, String plaintextPassword) {
        User user = users.findByUsername(username)
                .orElseThrow(() -> new IllegalArgumentException("Invalid credentials"));
        if (!user.activated() || user.passwordHash() == null) {
            throw new IllegalArgumentException("Invalid credentials");
        }
        if (!PasswordUtil.verify(plaintextPassword, user.passwordHash())) {
            throw new IllegalArgumentException("Invalid credentials");
        }
        return new LoginResult(user.applicantId(), user.role());
    }

    // Seeds an ADMIN account if none exists.
    public void seedAdmin(String username, String plaintextPassword) {
        if (users.adminExists()) return;
        UUID adminId = UUID.randomUUID();
        String hash = PasswordUtil.hash(plaintextPassword);
        users.insert(new User(adminId, username, hash, Role.ADMIN, true, null));
    }
}