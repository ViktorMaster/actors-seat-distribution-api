package org.example.cluster.reliability;

// Which cascade message: APPLY_FOR_OFFER (applicant → offer) or REMOVE_FROM_RATINGS (offer → applicant).
public enum CascadeKind {
    APPLY_FOR_OFFER,
    REMOVE_FROM_RATINGS
}