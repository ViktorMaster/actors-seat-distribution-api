package org.example.model;

import java.util.UUID;

public record RatedEntry(UUID applicantId, double examScore) implements Comparable<RatedEntry> {

    @Override
    public int compareTo(RatedEntry other) {
        // Descending by examScore; tiebreaker by applicantId for TreeSet uniqueness
        int cmp = Double.compare(other.examScore, this.examScore);
        if (cmp != 0) return cmp;
        return this.applicantId.compareTo(other.applicantId);
    }
}