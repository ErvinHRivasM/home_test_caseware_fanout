package com.caseware.fanout.infrastructure;

import com.caseware.fanout.domain.EngagementUpdateTask;
import com.caseware.fanout.domain.TaskStatus;
import com.caseware.fanout.ports.IdempotencyStorePort;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

public class InMemoryIdempotencyAdapter implements IdempotencyStorePort {

    private record LeaseEntry(Instant expiresAt) {}

    private final Map<String, LeaseEntry> leases = new ConcurrentHashMap<>();
    private final Map<String, EngagementUpdateTask> tasks = new ConcurrentHashMap<>();

    @Override
    public boolean tryAcquireLease(String idempotencyKey, Duration leaseTtl) {
        EngagementUpdateTask existing = tasks.get(idempotencyKey);
        if (existing != null && existing.status() == TaskStatus.COMPLETED) {
            return false;
        }
        Instant now = Instant.now();
        boolean[] acquired = {false};
        leases.compute(idempotencyKey, (k, current) -> {
            if (current == null || now.isAfter(current.expiresAt())) {
                acquired[0] = true;
                return new LeaseEntry(now.plus(leaseTtl));
            }
            return current;
        });
        return acquired[0];
    }

    @Override
    public void saveTaskState(EngagementUpdateTask task) {
        tasks.put(task.idempotencyKey(), task);
    }

    @Override
    public Optional<EngagementUpdateTask> findTask(String idempotencyKey) {
        return Optional.ofNullable(tasks.get(idempotencyKey));
    }

    @Override
    public void releaseLease(String idempotencyKey) {
        leases.remove(idempotencyKey);
    }
}