package org.example.model;

import java.util.UUID;

// Registry/API view of an offer (full row incl. browse metadata); the actor keeps only id/name/seatLimit.
public record OfferListing(
        UUID id,
        String name,
        int seatLimit,
        String university,
        String faculty,
        String speciality,
        String city
) {}