package org.example.protocol.command;

import org.apache.pekko.Done;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.pattern.StatusReply;
import org.example.cluster.reliability.CascadeKind;
import org.example.model.PriorityEntry;
import org.example.protocol.CborSerializable;

import java.util.List;
import java.util.UUID;

public sealed interface ApplicantCommand extends CborSerializable {
    record Initialize(UUID id, double examScore, ActorRef<StatusReply<Done>> replyTo) implements ApplicantCommand {}
    record AddPriorityEntry(PriorityEntry entry, ActorRef<StatusReply<Done>> replyTo) implements ApplicantCommand {}
    // Live placement status, no persistence; error if never initialized.
    record GetStatus(ActorRef<StatusReply<Status>> replyTo) implements ApplicantCommand {}

    // Reply payload for GetStatus.
    record Status(double examScore, UUID currentOfferId, List<PriorityEntry> priorities) {}

    // Reliably-delivered REMOVE_FROM_RATINGS from the evicting offer; deduped by (producerId, seqNr).
    record DeliverCascade(UUID producerId, long seqNr, CascadeKind kind,
                          double examScore, int priorityIndex) implements ApplicantCommand {}

    // Acknowledgement that an ApplyForOffer this applicant produced was durably processed.
    record CascadeAck(long seqNr) implements ApplicantCommand {}

    // Internal timer tick that drives redelivery of unacknowledged outbox entries.
    record RedeliverTick() implements ApplicantCommand {}
}