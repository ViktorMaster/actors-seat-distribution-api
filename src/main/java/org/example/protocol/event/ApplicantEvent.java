package org.example.protocol.event;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.annotation.JsonTypeName;
import org.example.cluster.reliability.OutboxEntry;
import org.example.model.PriorityEntry;

import java.util.UUID;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
    @JsonSubTypes.Type(value = ApplicantEvent.Registered.class,      name = "Registered"),
    @JsonSubTypes.Type(value = ApplicantEvent.PriorityAdded.class,   name = "PriorityAdded"),
    @JsonSubTypes.Type(value = ApplicantEvent.PlacedAt.class,        name = "PlacedAt"),
    @JsonSubTypes.Type(value = ApplicantEvent.Displaced.class,       name = "Displaced"),
    @JsonSubTypes.Type(value = ApplicantEvent.Unplaced.class,        name = "Unplaced"),
    @JsonSubTypes.Type(value = ApplicantEvent.OutboxEnqueued.class,  name = "OutboxEnqueued"),
    @JsonSubTypes.Type(value = ApplicantEvent.OutboxAcked.class,     name = "OutboxAcked"),
    @JsonSubTypes.Type(value = ApplicantEvent.CascadeProcessed.class, name = "CascadeProcessed")
})
public sealed interface ApplicantEvent {

    @JsonTypeName("Registered")
    @JsonIgnoreProperties(ignoreUnknown = true)
    record Registered(UUID id, double examScore) implements ApplicantEvent {}

    @JsonTypeName("PriorityAdded")
    @JsonIgnoreProperties(ignoreUnknown = true)
    record PriorityAdded(PriorityEntry entry) implements ApplicantEvent {}

    @JsonTypeName("PlacedAt")
    @JsonIgnoreProperties(ignoreUnknown = true)
    record PlacedAt(UUID offerId) implements ApplicantEvent {}

    @JsonTypeName("Displaced")
    @JsonIgnoreProperties(ignoreUnknown = true)
    record Displaced(UUID offerId) implements ApplicantEvent {}

    @JsonTypeName("Unplaced")
    @JsonIgnoreProperties(ignoreUnknown = true)
    record Unplaced() implements ApplicantEvent {}

    // A reliable cascade send was durably enqueued (atomically with the domain events above).
    @JsonTypeName("OutboxEnqueued")
    @JsonIgnoreProperties(ignoreUnknown = true)
    record OutboxEnqueued(OutboxEntry entry) implements ApplicantEvent {}

    // A previously-enqueued send was acknowledged as durably processed by its consumer.
    @JsonTypeName("OutboxAcked")
    @JsonIgnoreProperties(ignoreUnknown = true)
    record OutboxAcked(long seqNr) implements ApplicantEvent {}

    // Consumer-side dedup watermark advance: messages up to seqNr from producerId are done.
    @JsonTypeName("CascadeProcessed")
    @JsonIgnoreProperties(ignoreUnknown = true)
    record CascadeProcessed(UUID producerId, long seqNr) implements ApplicantEvent {}
}