package org.example.api.dto;

import java.util.UUID;

public record PriorityStatus(
        UUID offerId,
        String offerName,
        int seatLimit,
        int priorityIndex,
        boolean active
) {}