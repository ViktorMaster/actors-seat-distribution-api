package org.example.api.dto;

import java.util.UUID;

public record RatedEntryResponse(int rank, UUID applicantId, String username, double examScore) {}