package org.example.persistence;

import org.example.model.OfferListing;

import javax.sql.DataSource;
import java.sql.*;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

public class OfferRegistryRepository {

    private static final String COLUMNS = "id, name, seat_limit, university, faculty, speciality, city";

    // Filter criteria for list(); any field may be null/blank to mean "no constraint".
    public record OfferFilter(String university, String faculty, String speciality, String city) {}

    // A page of offers plus the total count of all rows matching the filter (ignoring page/size).
    public record OfferPage(List<OfferListing> items, int page, int size, long total) {}

    private final DataSource ds;

    public OfferRegistryRepository(DataSource ds) {
        this.ds = ds;
    }

    public void insert(UUID id, String name, int seatLimit,
                       String university, String faculty, String speciality, String city) {
        String sql = "INSERT INTO offers(" + COLUMNS + ") VALUES(?, ?, ?, ?, ?, ?, ?)";
        try (Connection conn = ds.getConnection(); PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, id);
            ps.setString(2, name);
            ps.setInt(3, seatLimit);
            ps.setString(4, university);
            ps.setString(5, faculty);
            ps.setString(6, speciality);
            ps.setString(7, city);
            ps.executeUpdate();
        } catch (SQLException e) {
            throw new RuntimeException("insert offer failed", e);
        }
    }

    public Optional<OfferListing> findById(UUID id) {
        String sql = "SELECT " + COLUMNS + " FROM offers WHERE id = ?";
        try (Connection conn = ds.getConnection(); PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(map(rs)) : Optional.empty();
            }
        } catch (SQLException e) {
            throw new RuntimeException("findById offer failed", e);
        }
    }

    public List<OfferListing> listAll() {
        String sql = "SELECT " + COLUMNS + " FROM offers ORDER BY created_at";
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            List<OfferListing> result = new ArrayList<>();
            while (rs.next()) result.add(map(rs));
            return result;
        } catch (SQLException e) {
            throw new RuntimeException("listAll offers failed", e);
        }
    }

    // Batch lookup by id — one query, used to enrich responses without N round-trips.
    public Map<UUID, OfferListing> findByIds(Set<UUID> ids) {
        if (ids == null || ids.isEmpty()) return Map.of();
        String sql = "SELECT " + COLUMNS + " FROM offers WHERE id = ANY(?)";
        try (Connection conn = ds.getConnection(); PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setArray(1, conn.createArrayOf("uuid", ids.toArray()));
            try (ResultSet rs = ps.executeQuery()) {
                Map<UUID, OfferListing> result = new HashMap<>();
                while (rs.next()) {
                    OfferListing o = map(rs);
                    result.put(o.id(), o);
                }
                return result;
            }
        } catch (SQLException e) {
            throw new RuntimeException("findByIds offers failed", e);
        }
    }

    // Server-side filtered + paginated listing for GET /offers.
    public OfferPage list(OfferFilter filter, int page, int size) {
        List<String> clauses = new ArrayList<>();
        List<String> params = new ArrayList<>();
        addIlike(clauses, params, "university", filter == null ? null : filter.university());
        addIlike(clauses, params, "faculty",    filter == null ? null : filter.faculty());
        addIlike(clauses, params, "speciality", filter == null ? null : filter.speciality());
        addIlike(clauses, params, "city",       filter == null ? null : filter.city());
        String where = clauses.isEmpty() ? "" : " WHERE " + String.join(" AND ", clauses);

        long total;
        List<OfferListing> items = new ArrayList<>();
        try (Connection conn = ds.getConnection()) {
            try (PreparedStatement ps = conn.prepareStatement("SELECT COUNT(*) FROM offers" + where)) {
                bind(ps, params, 0);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    total = rs.getLong(1);
                }
            }
            String sql = "SELECT " + COLUMNS + " FROM offers" + where
                    + " ORDER BY created_at LIMIT ? OFFSET ?";
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                int next = bind(ps, params, 0);
                ps.setInt(next + 1, size);
                ps.setInt(next + 2, (long) page * size > Integer.MAX_VALUE ? Integer.MAX_VALUE : page * size);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) items.add(map(rs));
                }
            }
        } catch (SQLException e) {
            throw new RuntimeException("list offers failed", e);
        }
        return new OfferPage(items, page, size, total);
    }

    private static void addIlike(List<String> clauses, List<String> params, String column, String value) {
        if (value != null && !value.isBlank()) {
            clauses.add(column + " ILIKE ?");
            params.add("%" + value.trim() + "%");
        }
    }

    // Binds params starting at index offset+1; returns the last index bound.
    private static int bind(PreparedStatement ps, List<String> params, int offset) throws SQLException {
        int i = offset;
        for (String p : params) {
            ps.setString(++i, p);
        }
        return i;
    }

    private static OfferListing map(ResultSet rs) throws SQLException {
        return new OfferListing(
                (UUID) rs.getObject("id"),
                rs.getString("name"),
                rs.getInt("seat_limit"),
                rs.getString("university"),
                rs.getString("faculty"),
                rs.getString("speciality"),
                rs.getString("city")
        );
    }
}