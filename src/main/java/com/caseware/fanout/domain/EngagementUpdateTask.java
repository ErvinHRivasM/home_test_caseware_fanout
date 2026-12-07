package com.caseware.fanout.domain;

import java.time.Instant;
import java.util.UUID;

/**
 * Tracks execution state and idempotency for a single (eventId, engagementId) unit of work.
 */
public record EngagementUpdateTask(
        String idempotencyKey,
        UUID eventId,
        String engagementId,
        String firmId,
        DataRegion region,
        TaskStatus status,
        int attemptCount,
        String lastError,
        Instant updatedAt
) {
    public static String buildKey(UUID eventId, String engagementId) {
        return eventId.toString() + ":" + engagementId;
    }
}
