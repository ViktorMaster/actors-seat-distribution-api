package org.example.model;

import java.util.UUID;

public record User(
        UUID applicantId,
        String username,
        String passwordHash,    // null until activated
        Role role,
        boolean activated,
        String activationToken  // null after activation
) {}