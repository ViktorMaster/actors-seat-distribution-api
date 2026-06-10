package org.example.api.dto;

public record ActivateRequest(String username, String activationToken, String password) {}