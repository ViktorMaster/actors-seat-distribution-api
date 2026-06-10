package org.example.api.dto;

import java.util.UUID;

public record AddPriorityRequest(UUID offerId, int priorityIndex) {}