package org.example.persistence;

import javax.sql.DataSource;
import java.sql.*;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public class RatingArchiveRepository {

    public enum JobStatus { IN_PROGRESS, COMPLETE, ABORTED }

    public record JobSummary(
            UUID archiveId,
            JobStatus status,
            Instant startedAt,
            Instant completedAt,
            Integer offerCount) {}

    private final DataSource ds;

    public RatingArchiveRepository(DataSource ds) {
        this.ds = ds;
    }

    public void createJob(UUID archiveId) {
        String sql = "INSERT INTO archive_jobs(archive_id, status) VALUES(?, 'IN_PROGRESS')";
        try (Connection conn = ds.getConnection(); PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, archiveId);
            ps.executeUpdate();
        } catch (SQLException e) {
            throw new RuntimeException("createJob failed", e);
        }
    }

    public void insertRating(UUID archiveId, UUID offerId, String ratingsJson) {
        String sql = "INSERT INTO rating_archives(archive_id, offer_id, ratings) VALUES(?, ?, ?::jsonb)";
        try (Connection conn = ds.getConnection(); PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, archiveId);
            ps.setObject(2, offerId);
            ps.setString(3, ratingsJson);
            ps.executeUpdate();
        } catch (SQLException e) {
            throw new RuntimeException("insertRating failed", e);
        }
    }

    public void completeJob(UUID archiveId, int offerCount) {
        String sql = """
                UPDATE archive_jobs
                   SET status = 'COMPLETE', completed_at = now(), offer_count = ?
                 WHERE archive_id = ?
                """;
        try (Connection conn = ds.getConnection(); PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setInt(1, offerCount);
            ps.setObject(2, archiveId);
            ps.executeUpdate();
        } catch (SQLException e) {
            throw new RuntimeException("completeJob failed", e);
        }
    }

    public void abortJob(UUID archiveId) {
        String sql = "UPDATE archive_jobs SET status = 'ABORTED' WHERE archive_id = ?";
        try (Connection conn = ds.getConnection(); PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, archiveId);
            ps.executeUpdate();
        } catch (SQLException e) {
            throw new RuntimeException("abortJob failed", e);
        }
    }

    public record ArchiveListItem(UUID archiveId, JobStatus status, Instant archivedAt) {}

    // Every archive job, newest first; archivedAt is the completion time (null until complete).
    public List<ArchiveListItem> listAll() {
        String sql = """
                SELECT archive_id, status, completed_at
                  FROM archive_jobs
                 ORDER BY started_at DESC
                """;
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            List<ArchiveListItem> items = new ArrayList<>();
            while (rs.next()) {
                Timestamp completedTs = rs.getTimestamp("completed_at");
                items.add(new ArchiveListItem(
                        (UUID) rs.getObject("archive_id"),
                        JobStatus.valueOf(rs.getString("status")),
                        completedTs != null ? completedTs.toInstant() : null));
            }
            return items;
        } catch (SQLException e) {
            throw new RuntimeException("listAll failed", e);
        }
    }

    // A lightweight index row for an archived offer — id and name only, no ratings.
    public record ArchivedOfferSummary(UUID offerId, String name) {}

    // A page of archived-offer summaries plus the total offer count in the archive.
    public record ArchivedOfferPage(List<ArchivedOfferSummary> items, int page, int size, long total) {}

    // Paginated offer index for an archive — id + name only, never the rated lists.
    public ArchivedOfferPage listArchivedOffers(UUID archiveId, int page, int size) {
        long total;
        List<ArchivedOfferSummary> items = new ArrayList<>();
        try (Connection conn = ds.getConnection()) {
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT COUNT(*) FROM rating_archives WHERE archive_id = ?")) {
                ps.setObject(1, archiveId);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    total = rs.getLong(1);
                }
            }
            String sql = """
                    SELECT offer_id, ratings->>'name' AS name
                      FROM rating_archives
                     WHERE archive_id = ?
                     ORDER BY offer_id
                     LIMIT ? OFFSET ?
                    """;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setObject(1, archiveId);
                ps.setInt(2, size);
                ps.setInt(3, (long) page * size > Integer.MAX_VALUE ? Integer.MAX_VALUE : page * size);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        items.add(new ArchivedOfferSummary(
                                (UUID) rs.getObject("offer_id"),
                                rs.getString("name")));
                    }
                }
            }
        } catch (SQLException e) {
            throw new RuntimeException("listArchivedOffers failed", e);
        }
        return new ArchivedOfferPage(items, page, size, total);
    }

    // Fetches one archived offer's full snapshot JSON (metadata + ranked ratings), if present.
    public Optional<String> fetchArchivedOffer(UUID archiveId, UUID offerId) {
        String sql = """
                SELECT ratings::text AS ratings
                  FROM rating_archives
                 WHERE archive_id = ? AND offer_id = ?
                """;
        try (Connection conn = ds.getConnection(); PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, archiveId);
            ps.setObject(2, offerId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(rs.getString("ratings")) : Optional.empty();
            }
        } catch (SQLException e) {
            throw new RuntimeException("fetchArchivedOffer failed", e);
        }
    }

    public Optional<JobSummary> statusOf(UUID archiveId) {
        String sql = """
                SELECT archive_id, status, started_at, completed_at, offer_count
                  FROM archive_jobs WHERE archive_id = ?
                """;
        try (Connection conn = ds.getConnection(); PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, archiveId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return Optional.empty();
                Timestamp completedTs = rs.getTimestamp("completed_at");
                return Optional.of(new JobSummary(
                        (UUID) rs.getObject("archive_id"),
                        JobStatus.valueOf(rs.getString("status")),
                        rs.getTimestamp("started_at").toInstant(),
                        completedTs != null ? completedTs.toInstant() : null,
                        rs.getObject("offer_count") != null ? rs.getInt("offer_count") : null
                ));
            }
        } catch (SQLException e) {
            throw new RuntimeException("statusOf failed", e);
        }
    }
}