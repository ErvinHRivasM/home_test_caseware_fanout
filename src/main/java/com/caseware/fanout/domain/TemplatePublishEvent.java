package com.caseware.fanout.domain;

import java.time.Instant;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * Immutable domain event representing a template version state transition.
 * Includes DAG ancestry metadata so workers can evaluate non-linear version histories
 * and previously declined intermediate versions without querying external graph stores.
 *
 * @param eventId               Unique event identifier from the transactional outbox.
 * @param templateId            Identifier of the product template (1 of ~40 products).
 * @param targetVersion         The version being published or withdrawn (e.g., "2026.2.1").
 * @param fallbackVersion       Prior valid version to revert to if this event is a withdrawal.
 * @param ancestorVersions      Complete transitive set of ancestor versions in the template DAG.
 * @param globalSummaryId       Pre-computed immutable summary identifier in the Global Control Plane.
 * @param eventType             Whether this version is PUBLISHED or WITHDRAWN.
 * @param sequenceNumber        Monotonically increasing sequence per template for out-of-order protection.
 * @param occurredAt            Timestamp when the template state change occurred.
 */
public record TemplatePublishEvent(
        UUID eventId,
        String templateId,
        String targetVersion,
        String fallbackVersion,
        Set<String> ancestorVersions,
        String globalSummaryId,
        PublishEventType eventType,
        long sequenceNumber,
        Instant occurredAt
) {
    public TemplatePublishEvent {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(templateId, "templateId must not be null");
        Objects.requireNonNull(targetVersion, "targetVersion must not be null");
        Objects.requireNonNull(eventType, "eventType must not be null");
        Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        ancestorVersions = ancestorVersions == null ? Set.of() : Set.copyOf(ancestorVersions);
    }

    public boolean isWithdrawal() {
        return eventType == PublishEventType.WITHDRAWN;
    }
}