package org.example.model;

import java.util.UUID;

public record Offer(
        UUID id,
        String name,
        int seatLimit
) {}