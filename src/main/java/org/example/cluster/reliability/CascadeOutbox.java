package org.example.cluster.reliability;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import org.example.protocol.CborSerializable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

// Durable-outbox bookkeeping: producer pending-sends plus the consumer dedup watermark, held in entity state.
@JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
public class CascadeOutbox implements CborSerializable {

    // Next sequence number to assign to an outgoing cascade send (per producer).
    public long nextSeqNr = 1L;

    // Bumped on every enqueue or ack; carried on Reconcile messages to the in-flight counter.
    public long outboxVersion = 0L;

    // Unacknowledged outgoing sends, in insertion order.
    public List<OutboxEntry> pending = new ArrayList<>();

    // Consumer dedup watermark: producer id (as string) → highest processed seqNr.
    public Map<String, Long> lastProcessed = new HashMap<>();

    public CascadeOutbox() {}

    // Builds the next entry from nextSeqNr without mutating state; the event handler applies it.
    public OutboxEntry nextEntry(long offsetFromHead, UUID destId, CascadeKind kind,
                                 double examScore, int priorityIndex) {
        return new OutboxEntry(nextSeqNr + offsetFromHead, destId, kind, examScore, priorityIndex);
    }

    public void applyEnqueued(OutboxEntry entry) {
        pending.add(entry);
        if (entry.seqNr() >= nextSeqNr) {
            nextSeqNr = entry.seqNr() + 1;
        }
        outboxVersion++;
    }

    public void applyAcked(long seqNr) {
        pending.removeIf(e -> e.seqNr() == seqNr);
        outboxVersion++;
    }

    // The seq numbers of all unacknowledged sends; used to reconcile the in-flight counter.
    public Set<Long> pendingSeqNrs() {
        Set<Long> result = new HashSet<>();
        for (OutboxEntry e : pending) result.add(e.seqNr());
        return result;
    }

    // True while the entry is still awaiting acknowledgement (guards a duplicate/late ack).
    public boolean isPending(long seqNr) {
        return pending.stream().anyMatch(e -> e.seqNr() == seqNr);
    }

    public boolean hasPending() {
        return !pending.isEmpty();
    }

    // The in-flight entry per destination (lowest seqNr) — what the redelivery driver resends.
    public List<OutboxEntry> sendableHeads() {
        Map<UUID, OutboxEntry> headByDest = new HashMap<>();
        for (OutboxEntry e : pending) {
            OutboxEntry cur = headByDest.get(e.destId());
            if (cur == null || e.seqNr() < cur.seqNr()) {
                headByDest.put(e.destId(), e);
            }
        }
        return new ArrayList<>(headByDest.values());
    }

    // A redelivery of an already-processed message (must be re-acked but not reprocessed).
    public boolean isDuplicate(UUID producerId, long seqNr) {
        Long hw = lastProcessed.get(producerId.toString());
        return hw != null && seqNr <= hw;
    }

    public void applyProcessed(UUID producerId, long seqNr) {
        lastProcessed.merge(producerId.toString(), seqNr, Math::max);
    }
}