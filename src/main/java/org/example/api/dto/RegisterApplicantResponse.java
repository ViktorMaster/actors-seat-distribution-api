package org.example.api.dto;

import java.util.UUID;

public record RegisterApplicantResponse(UUID applicantId, String activationToken) {}