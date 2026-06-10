package org.example.persistence;

import org.example.auth.DuplicateUsernameException;
import org.example.model.Role;
import org.example.model.User;

import javax.sql.DataSource;
import java.sql.*;
import java.util.Optional;
import java.util.UUID;

public class UserRepository {

    private final DataSource ds;

    public UserRepository(DataSource ds) {
        this.ds = ds;
    }

    public void insert(User user) {
        String sql = "INSERT INTO users(applicant_id, username, password_hash, role, activated, activation_token) VALUES(?, ?, ?, ?, ?, ?)";
        try (Connection conn = ds.getConnection(); PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, user.applicantId());
            ps.setString(2, user.username());
            ps.setString(3, user.passwordHash());
            ps.setString(4, user.role().name());
            ps.setBoolean(5, user.activated());
            ps.setString(6, user.activationToken());
            ps.executeUpdate();
        } catch (SQLException e) {
            if ("23505".equals(e.getSQLState())) {
                throw new DuplicateUsernameException(user.username());
            }
            throw new RuntimeException("insert user failed", e);
        }
    }

    public Optional<User> findByUsername(String username) {
        String sql = "SELECT applicant_id, username, password_hash, role, activated, activation_token FROM users WHERE username = ?";
        try (Connection conn = ds.getConnection(); PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, username);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(map(rs)) : Optional.empty();
            }
        } catch (SQLException e) {
            throw new RuntimeException("findByUsername failed", e);
        }
    }

    public Optional<User> findByApplicantId(UUID applicantId) {
        String sql = "SELECT applicant_id, username, password_hash, role, activated, activation_token FROM users WHERE applicant_id = ?";
        try (Connection conn = ds.getConnection(); PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, applicantId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(map(rs)) : Optional.empty();
            }
        } catch (SQLException e) {
            throw new RuntimeException("findByApplicantId failed", e);
        }
    }

    public void markActivated(UUID applicantId, String passwordHash) {
        String sql = "UPDATE users SET activated = true, password_hash = ?, activation_token = NULL WHERE applicant_id = ?";
        try (Connection conn = ds.getConnection(); PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, passwordHash);
            ps.setObject(2, applicantId);
            ps.executeUpdate();
        } catch (SQLException e) {
            throw new RuntimeException("markActivated failed", e);
        }
    }

    // Batch lookup of usernames by applicant id — one query, used to enrich rated lists.
    public java.util.Map<UUID, String> findUsernames(java.util.Set<UUID> applicantIds) {
        if (applicantIds == null || applicantIds.isEmpty()) return java.util.Map.of();
        String sql = "SELECT applicant_id, username FROM users WHERE applicant_id = ANY(?)";
        try (Connection conn = ds.getConnection(); PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setArray(1, conn.createArrayOf("uuid", applicantIds.toArray()));
            try (ResultSet rs = ps.executeQuery()) {
                java.util.Map<UUID, String> result = new java.util.HashMap<>();
                while (rs.next()) {
                    result.put((UUID) rs.getObject("applicant_id"), rs.getString("username"));
                }
                return result;
            }
        } catch (SQLException e) {
            throw new RuntimeException("findUsernames failed", e);
        }
    }

    public boolean adminExists() {
        String sql = "SELECT 1 FROM users WHERE role = 'ADMIN' LIMIT 1";
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            return rs.next();
        } catch (SQLException e) {
            throw new RuntimeException("adminExists check failed", e);
        }
    }

    private static User map(ResultSet rs) throws SQLException {
        return new User(
                (UUID) rs.getObject("applicant_id"),
                rs.getString("username"),
                rs.getString("password_hash"),
                Role.valueOf(rs.getString("role")),
                rs.getBoolean("activated"),
                rs.getString("activation_token")
        );
    }
}