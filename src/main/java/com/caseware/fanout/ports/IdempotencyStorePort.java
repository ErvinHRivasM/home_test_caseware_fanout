package com.caseware.fanout.ports;

import com.caseware.fanout.domain.EngagementUpdateTask;
import java.time.Duration;
import java.util.Optional;

/**
 * Distributed idempotency store (e.g., DynamoDB conditional writes) preventing duplicate
 * execution of the expensive ~1 minute downstream call when SQS/EventBridge redelivers messages.
 */
public interface IdempotencyStorePort {

    /**
     * Attempts to claim an execution lease for the given idempotency key.
     *
     * @return true if the lease was acquired; false if already completed or currently leased.
     */
    boolean tryAcquireLease(String idempotencyKey, Duration leaseTtl);

    void saveTaskState(EngagementUpdateTask task);

    Optional<EngagementUpdateTask> findTask(String idempotencyKey);

    void releaseLease(String idempotencyKey);
}