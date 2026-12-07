package com.caseware.fanout.domain;

import java.util.Objects;
import java.util.Set;

/**
 * Lightweight projection of an Engagement File stored in the regional Metadata Index.
 * Allows O(1) evaluation of pending updates without incurring the ~1 minute legacy rehydration penalty.
 */
public record EngagementMetadata(
        String engagementId,
        String firmId,
        DataRegion region,
        String templateId,
        String baseVersion,
        String pendingVersion,
        String pendingSummaryId,
        Set<String> declinedVersions,
        boolean includesDeclinedChanges,
        long lastAppliedSequence
) {
    public EngagementMetadata {
        Objects.requireNonNull(engagementId, "engagementId must not be null");
        Objects.requireNonNull(firmId, "firmId must not be null");
        Objects.requireNonNull(region, "region must not be null");
        Objects.requireNonNull(templateId, "templateId must not be null");
        Objects.requireNonNull(baseVersion, "baseVersion must not be null");
        declinedVersions = declinedVersions == null ? Set.of() : Set.copyOf(declinedVersions);
    }

    /**
     * Evaluates a template publish or withdrawal event against this engagement's version state
     * using {@link VersionDagResolver} and enforces monotonic sequence ordering.
     */
    public EngagementMetadata evaluateEvent(TemplatePublishEvent event) {
        if (!this.templateId.equals(event.templateId())) {
            return this;
        }
        // Protect against out-of-order event delivery
        if (event.sequenceNumber() <= this.lastAppliedSequence) {
            return this;
        }

        VersionDagResolver.EvaluationResult resolution = VersionDagResolver.resolve(
                this.baseVersion,
                this.pendingVersion,
                this.declinedVersions,
                event
        );

        return new EngagementMetadata(
                this.engagementId,
                this.firmId,
                this.region,
                this.templateId,
                this.baseVersion,
                resolution.nextPendingVersion(),
                resolution.nextPendingSummaryId(),
                this.declinedVersions,
                resolution.includesDeclinedChanges(),
                event.sequenceNumber()
        );
    }
}