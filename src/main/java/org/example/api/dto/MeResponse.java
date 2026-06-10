package org.example.api.dto;

import java.util.List;
import java.util.UUID;

public record MeResponse(
        String username,
        double examScore,
        UUID currentOfferId,
        boolean unplaced,
        List<PriorityStatus> priorities
) {}