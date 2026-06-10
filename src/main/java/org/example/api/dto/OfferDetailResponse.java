package org.example.api.dto;

import java.util.List;
import java.util.UUID;

public record OfferDetailResponse(
        UUID id,
        String name,
        int seatLimit,
        String university,
        String faculty,
        String speciality,
        String city,
        List<RatedEntryResponse> ratings
) {}