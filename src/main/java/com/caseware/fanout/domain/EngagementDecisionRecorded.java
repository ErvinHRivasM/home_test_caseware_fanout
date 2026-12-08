package com.caseware.fanout.domain;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Domain event recorded when a practitioner accepts or declines a template version
 * on a specific engagement, enabling atomic metadata reconciliation and audit history.
 */
public record EngagementDecisionRecorded(
        UUID decisionId,
        String engagementId,
        String firmId,
        DataRegion region,
        String templateId,
        String version,
        String summaryId,
        String summarySha256,
        DecisionType decisionType,
        long sequenceNumber,
        Instant decidedAt
) {
    public enum DecisionType {
        ACCEPTED,
        DECLINED
    }

    public EngagementDecisionRecorded {
        Objects.requireNonNull(decisionId, "decisionId is required");
        Objects.requireNonNull(engagementId, "engagementId is required");
        Objects.requireNonNull(firmId, "firmId is required");
        Objects.requireNonNull(region, "region is required");
        Objects.requireNonNull(templateId, "templateId is required");
        Objects.requireNonNull(version, "version is required");
        Objects.requireNonNull(decisionType, "decisionType is required");
        Objects.requireNonNull(decidedAt, "decidedAt is required");
        if (sequenceNumber <= 0) {
            throw new IllegalArgumentException("sequenceNumber must be positive");
        }
    }
}