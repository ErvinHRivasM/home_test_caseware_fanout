package com.caseware.fanout.infrastructure;

import com.caseware.fanout.domain.DataRegion;
import com.caseware.fanout.domain.EngagementDecisionRecorded;
import com.caseware.fanout.domain.EngagementMetadata;
import com.caseware.fanout.ports.EngagementIndexPort;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class InMemoryEngagementIndexAdapter implements EngagementIndexPort {

    private final Map<String, EngagementMetadata> store = new ConcurrentHashMap<>();

    public void seed(EngagementMetadata metadata) {
        store.put(metadata.engagementId(), metadata);
    }

    @Override
    public Page findActiveByTemplateAndRegion(String templateId, DataRegion region, String cursor, int pageSize) {
        List<EngagementMetadata> matching = store.values().stream()
                .filter(m -> m.templateId().equals(templateId) && m.region() == region)
                .sorted(Comparator.comparing(EngagementMetadata::engagementId))
                .toList();

        int startIndex = 0;
        if (cursor != null && !cursor.isBlank()) {
            startIndex = Integer.parseInt(cursor);
        }
        if (startIndex >= matching.size()) {
            return new Page(List.of(), null);
        }
        int endIndex = Math.min(startIndex + pageSize, matching.size());
        String nextCursor = endIndex < matching.size() ? String.valueOf(endIndex) : null;
        return new Page(matching.subList(startIndex, endIndex), nextCursor);
    }

    @Override
    public boolean compareAndSwapMetadata(EngagementMetadata updated) {
        return store.compute(updated.engagementId(), (id, current) -> {
            if (current == null) {
                return updated;
            }
            if (updated.lastAppliedSequence() < current.lastAppliedSequence()) {
                return current;
            }
            return updated;
        }) == updated;
    }

    @Override
    public boolean applyDecision(EngagementDecisionRecorded decision) {
        final boolean[] applied = {false};
        store.computeIfPresent(decision.engagementId(), (id, current) -> {
            if (decision.sequenceNumber() < current.lastAppliedSequence()) {
                return current;
            }
            Set<String> updatedDeclined = new HashSet<>(current.declinedVersions());
            String newBaseVersion = current.baseVersion();
            String newPendingVersion = current.pendingVersion();
            String newPendingSummaryId = current.pendingSummaryId();
            boolean newIncludesDeclined = current.includesDeclinedChanges();

            if (decision.decisionType() == EngagementDecisionRecorded.DecisionType.DECLINED) {
                updatedDeclined.add(decision.version());
                if (decision.version().equals(current.pendingVersion())) {
                    newPendingVersion = null;
                    newPendingSummaryId = null;
                    newIncludesDeclined = false;
                }
            } else if (decision.decisionType() == EngagementDecisionRecorded.DecisionType.ACCEPTED) {
                newBaseVersion = decision.version();
                updatedDeclined.remove(decision.version());
                if (decision.version().equals(current.pendingVersion())) {
                    newPendingVersion = null;
                    newPendingSummaryId = null;
                    newIncludesDeclined = false;
                }
            }

            applied[0] = true;
            return new EngagementMetadata(
                    current.engagementId(),
                    current.firmId(),
                    current.region(),
                    current.templateId(),
                    newBaseVersion,
                    newPendingVersion,
                    newPendingSummaryId,
                    updatedDeclined,
                    newIncludesDeclined,
                    decision.sequenceNumber()
            );
        });
        return applied[0];
    }

    @Override
    public Optional<EngagementMetadata> findById(String engagementId) {
        return Optional.ofNullable(store.get(engagementId));
    }
}