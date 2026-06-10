package org.example.api.dto;

import java.time.Instant;
import java.util.UUID;

public record ArchiveListItemResponse(UUID archiveId, String status, Instant archivedAt) {}