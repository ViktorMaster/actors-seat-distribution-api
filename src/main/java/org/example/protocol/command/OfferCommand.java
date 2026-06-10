package org.example.protocol.command;

import org.apache.pekko.Done;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.pattern.StatusReply;
import org.example.cluster.reliability.CascadeKind;
import org.example.model.RatedEntry;
import org.example.protocol.CborSerializable;

import java.util.List;
import java.util.UUID;

public sealed interface OfferCommand extends CborSerializable {
    record Initialize(UUID id, String name, int seatLimit, ActorRef<StatusReply<Done>> replyTo) implements OfferCommand {}
    record GetRatings(ActorRef<List<RatedEntry>> replyTo) implements OfferCommand {}

    // Reliably-delivered APPLY_FOR_OFFER from an applicant; deduped by (producerId, seqNr).
    record DeliverCascade(UUID producerId, long seqNr, CascadeKind kind,
                          double examScore, int priorityIndex) implements OfferCommand {}

    // Acknowledgement that a RemoveFromRatings this offer produced was durably processed.
    record CascadeAck(long seqNr) implements OfferCommand {}

    // Internal timer tick that drives redelivery of unacknowledged outbox entries.
    record RedeliverTick() implements OfferCommand {}
}