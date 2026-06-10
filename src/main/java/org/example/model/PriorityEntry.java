package org.example.model;

import java.util.UUID;

public record PriorityEntry(UUID offerId, int priorityIndex) implements Comparable<PriorityEntry> {

    @Override
    public int compareTo(PriorityEntry other) {
        // Ascending by priorityIndex; tiebreaker by offerId for TreeSet uniqueness
        int cmp = Integer.compare(this.priorityIndex, other.priorityIndex);
        if (cmp != 0) return cmp;
        return this.offerId.compareTo(other.offerId);
    }
}