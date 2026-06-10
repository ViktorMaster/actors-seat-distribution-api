package org.example.cluster.reliability;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.UUID;

// One unacknowledged cascade send in a producer's durable outbox; a plain record for Jackson round-trips.
@JsonIgnoreProperties(ignoreUnknown = true)
public record OutboxEntry(long seqNr, UUID destId, CascadeKind kind, double examScore, int priorityIndex) {
}