package org.example.api.dto;

import java.util.List;

public record OfferPageResponse(
        List<OfferSummaryResponse> items,
        int page,
        int size,
        long total
) {}