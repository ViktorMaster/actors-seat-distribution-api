package org.example.api.dto;

public record RegisterOfferRequest(
        String name,
        int seatLimit,
        String university,
        String faculty,
        String speciality,
        String city
) {}