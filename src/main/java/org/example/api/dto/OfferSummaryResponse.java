package org.example.api.dto;

import java.util.UUID;

public record OfferSummaryResponse(
        UUID id,
        String name,
        int seatLimit,
        String university,
        String faculty,
        String speciality,
        String city
) {}