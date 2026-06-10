package org.example.api.dto;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

// Archive header plus a page of its offer index (ids + names only).
public record ArchiveDetailResponse(
        UUID archiveId,
        Instant completedAt,
        Integer offerCount,
        List<ArchiveOfferSummaryResponse> offers,
        int page,
        int size,
        long total) {}