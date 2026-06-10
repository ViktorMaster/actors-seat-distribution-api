package org.example.protocol.event;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.annotation.JsonTypeName;
import org.example.cluster.reliability.OutboxEntry;

import java.util.UUID;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
    @JsonSubTypes.Type(value = OfferEvent.Registered.class,        name = "Registered"),
    @JsonSubTypes.Type(value = OfferEvent.ApplicantRated.class,    name = "ApplicantRated"),
    @JsonSubTypes.Type(value = OfferEvent.ApplicantEvicted.class,  name = "ApplicantEvicted"),
    @JsonSubTypes.Type(value = OfferEvent.OutboxEnqueued.class,    name = "OutboxEnqueued"),
    @JsonSubTypes.Type(value = OfferEvent.OutboxAcked.class,       name = "OutboxAcked"),
    @JsonSubTypes.Type(value = OfferEvent.CascadeProcessed.class,  name = "CascadeProcessed")
})
public sealed interface OfferEvent {

    @JsonTypeName("Registered")
    @JsonIgnoreProperties(ignoreUnknown = true)
    record Registered(UUID id, String name, int seatLimit) implements OfferEvent {}

    @JsonTypeName("ApplicantRated")
    @JsonIgnoreProperties(ignoreUnknown = true)
    record ApplicantRated(UUID applicantId, double examScore) implements OfferEvent {}

    @JsonTypeName("ApplicantEvicted")
    @JsonIgnoreProperties(ignoreUnknown = true)
    record ApplicantEvicted(UUID applicantId) implements OfferEvent {}

    // A reliable cascade send was durably enqueued (atomically with the domain events above).
    @JsonTypeName("OutboxEnqueued")
    @JsonIgnoreProperties(ignoreUnknown = true)
    record OutboxEnqueued(OutboxEntry entry) implements OfferEvent {}

    // A previously-enqueued send was acknowledged as durably processed by its consumer.
    @JsonTypeName("OutboxAcked")
    @JsonIgnoreProperties(ignoreUnknown = true)
    record OutboxAcked(long seqNr) implements OfferEvent {}

    // Consumer-side dedup watermark advance: messages up to seqNr from producerId are done.
    @JsonTypeName("CascadeProcessed")
    @JsonIgnoreProperties(ignoreUnknown = true)
    record CascadeProcessed(UUID producerId, long seqNr) implements OfferEvent {}
}