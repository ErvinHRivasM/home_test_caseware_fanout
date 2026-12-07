package com.caseware.fanout.infrastructure;

import com.caseware.fanout.domain.DataRegion;
import com.caseware.fanout.domain.EngagementMetadata;
import com.caseware.fanout.ports.EngagementIndexPort;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

public class InMemoryEngagementIndexAdapter implements EngagementIndexPort {

    private final Map<String, EngagementMetadata> store = new ConcurrentHashMap<>();

    public void seed(EngagementMetadata metadata) {
        store.put(metadata.engagementId(), metadata);
    }

    @Override
    public Page findActiveByTemplateAndRegion(String templateId, DataRegion region, String cursor, int pageSize) {
        List<EngagementMetadata> matching = store.values().stream()
                .filter(e -> e.templateId().equals(templateId) && e.region() == region)
                .sorted(Comparator.comparing(EngagementMetadata::engagementId))
                .toList();

        int startIdx = (cursor == null || cursor.isBlank()) ? 0 : Integer.parseInt(cursor);
        if (startIdx >= matching.size()) {
            return new Page(List.of(), null);
        }

        int endIdx = Math.min(startIdx + pageSize, matching.size());
        String nextCursor = endIdx < matching.size() ? String.valueOf(endIdx) : null;
        return new Page(matching.subList(startIdx, endIdx), nextCursor);
    }

    @Override
    public boolean compareAndSwapMetadata(EngagementMetadata updated) {
        AtomicBoolean swapped = new AtomicBoolean(false);
        store.compute(updated.engagementId(), (id, existing) -> {
            if (existing == null || updated.lastAppliedSequence() >= existing.lastAppliedSequence()) {
                swapped.set(true);
                return updated;
            }
            return existing;
        });
        return swapped.get();
    }

    @Override
    public Optional<EngagementMetadata> findById(String engagementId) {
        return Optional.ofNullable(store.get(engagementId));
    }
}