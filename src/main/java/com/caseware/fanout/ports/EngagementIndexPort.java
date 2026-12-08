package com.caseware.fanout.ports;

import com.caseware.fanout.domain.DataRegion;
import com.caseware.fanout.domain.EngagementDecisionRecorded;
import com.caseware.fanout.domain.EngagementMetadata;

import java.util.List;
import java.util.Optional;

/**
 * Port for querying and updating the regional lightweight Engagement Metadata Index.
 */
public interface EngagementIndexPort {

    record Page(List<EngagementMetadata> items, String nextCursor) {
        public boolean hasMore() {
            return nextCursor != null && !nextCursor.isBlank();
        }
    }

    /**
     * Streams active engagements for a given template within a strict data residency region.
     * Supports cursor-based pagination to handle firms with 40,000+ engagements safely in memory.
     */
    Page findActiveByTemplateAndRegion(String templateId, DataRegion region, String cursor, int pageSize);

    /**
     * Atomically updates the engagement metadata projection using optimistic concurrency
     * (sequenceNumber check) to prevent stale overwrites.
     */
    boolean compareAndSwapMetadata(EngagementMetadata updatedMetadata);

    Optional<EngagementMetadata> findById(String engagementId);

    boolean applyDecision(EngagementDecisionRecorded decision);
}