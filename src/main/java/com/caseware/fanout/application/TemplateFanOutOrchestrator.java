package com.caseware.fanout.application;

import com.caseware.fanout.domain.*;
import com.caseware.fanout.ports.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Core orchestration worker responsible for fanning out a Product Template publish or withdrawal
 * event to all affected customer engagements within a single Data Residency Region.
 */
public class TemplateFanOutOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(TemplateFanOutOrchestrator.class);

    private final DataRegion region;
    private final EngagementIndexPort indexPort;
    private final DownstreamEngagementPort downstreamPort;
    private final IdempotencyStorePort idempotencyPort;
    private final DeadLetterQueuePort dlqPort;
    private final FanOutMetricsPort metricsPort;
    private final AdaptiveTokenBucketLimiter rateLimiter;
    private final SimpleCircuitBreaker circuitBreaker;
    private final RetryBackoffPolicy backoffPolicy;

    private final int pageSize;
    private final int maxRetries;
    private final Duration leaseTtl;
    private final Duration downstreamCallTimeout;

    public TemplateFanOutOrchestrator(
            DataRegion region,
            EngagementIndexPort indexPort,
            DownstreamEngagementPort downstreamPort,
            IdempotencyStorePort idempotencyPort,
            DeadLetterQueuePort dlqPort,
            FanOutMetricsPort metricsPort,
            AdaptiveTokenBucketLimiter rateLimiter,
            SimpleCircuitBreaker circuitBreaker,
            RetryBackoffPolicy backoffPolicy,
            int pageSize,
            int maxRetries,
            Duration leaseTtl,
            Duration downstreamCallTimeout
    ) {
        this.region = region;
        this.indexPort = indexPort;
        this.downstreamPort = downstreamPort;
        this.idempotencyPort = idempotencyPort;
        this.dlqPort = dlqPort;
        this.metricsPort = metricsPort;
        this.rateLimiter = rateLimiter;
        this.circuitBreaker = circuitBreaker;
        this.backoffPolicy = backoffPolicy;
        this.pageSize = pageSize;
        this.maxRetries = maxRetries;
        this.leaseTtl = leaseTtl;
        this.downstreamCallTimeout = downstreamCallTimeout;
    }

    public FanOutExecutionReport processTemplateEvent(TemplatePublishEvent event) {
        Instant start = Instant.now();
        log.info("Starting regional fan-out [region={}, eventId={}, templateId={}, version={}, type={}]",
                region, event.eventId(), event.templateId(), event.targetVersion(), event.eventType());

        AtomicInteger totalScanned = new AtomicInteger(0);
        AtomicInteger succeeded = new AtomicInteger(0);
        AtomicInteger skippedIdempotent = new AtomicInteger(0);
        AtomicInteger deadLettered = new AtomicInteger(0);

        String cursor = null;

        try (ExecutorService virtualExecutor = Executors.newVirtualThreadPerTaskExecutor()) {
            do {
                EngagementIndexPort.Page page = indexPort.findActiveByTemplateAndRegion(
                        event.templateId(), region, cursor, pageSize);

                List<Future<?>> batchFutures = new ArrayList<>(page.items().size());

                for (EngagementMetadata engagement : page.items()) {
                    totalScanned.incrementAndGet();
                    batchFutures.add(virtualExecutor.submit(() ->
                            processSingleEngagement(event, engagement, succeeded, skippedIdempotent, deadLettered)
                    ));
                }

                for (Future<?> future : batchFutures) {
                    try {
                        future.get();
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException("Fan-out interrupted during batch execution", ie);
                    } catch (ExecutionException ee) {
                        log.error("Unexpected uncaught worker failure", ee.getCause());
                    }
                }

                cursor = page.nextCursor();
            } while (cursor != null && !cursor.isBlank());
        }

        Duration elapsed = Duration.between(start, Instant.now());
        FanOutExecutionReport report = new FanOutExecutionReport(
                event.eventId(),
                event.templateId(),
                region,
                totalScanned.get(),
                succeeded.get(),
                skippedIdempotent.get(),
                deadLettered.get(),
                elapsed
        );

        log.info("Completed regional fan-out: {}", report);
        return report;
    }

    private void processSingleEngagement(
            TemplatePublishEvent event,
            EngagementMetadata currentMetadata,
            AtomicInteger succeeded,
            AtomicInteger skippedIdempotent,
            AtomicInteger deadLettered
    ) {
        String idempotencyKey = EngagementUpdateTask.buildKey(event.eventId(), currentMetadata.engagementId());

        Optional<EngagementUpdateTask> existingTask = idempotencyPort.findTask(idempotencyKey);
        if (existingTask.isPresent() && existingTask.get().status() == TaskStatus.COMPLETED) {
            skippedIdempotent.incrementAndGet();
            return;
        }

        if (!idempotencyPort.tryAcquireLease(idempotencyKey, leaseTtl)) {
            skippedIdempotent.incrementAndGet();
            return;
        }

        // Evaluate DAG rules and perform optimistic CAS update on the fast Metadata Index
        EngagementMetadata evaluated = currentMetadata.evaluateEvent(event);
        boolean casApplied = indexPort.compareAndSwapMetadata(evaluated);
        if (!casApplied) {
            // A newer event sequence already superseded this event; reload latest state
            evaluated = indexPort.findById(currentMetadata.engagementId()).orElse(evaluated);
            log.info("Optimistic CAS skipped stale update [engagementId={}, eventSeq={}, currentSeq={}]",
                    evaluated.engagementId(), event.sequenceNumber(), evaluated.lastAppliedSequence());
            idempotencyPort.saveTaskState(new EngagementUpdateTask(
                    idempotencyKey, event.eventId(), evaluated.engagementId(),
                    evaluated.firmId(), region, TaskStatus.COMPLETED, 0, null, Instant.now()
            ));
            skippedIdempotent.incrementAndGet();
            return;
        }

        metricsPort.recordIndexUpdateLatency(
                region, event.templateId(), Duration.between(event.occurredAt(), Instant.now()));

        // No pending update after evaluation -> complete without calling ~1-min downstream service
        if (evaluated.pendingVersion() == null && !event.isWithdrawal()) {
            idempotencyPort.saveTaskState(new EngagementUpdateTask(
                    idempotencyKey, event.eventId(), evaluated.engagementId(),
                    evaluated.firmId(), region, TaskStatus.COMPLETED, 0, null, Instant.now()
            ));
            succeeded.incrementAndGet();
            return;
        }

        executeDownstreamWithResilience(event, evaluated, idempotencyKey, succeeded, deadLettered);
    }

    private void executeDownstreamWithResilience(
            TemplatePublishEvent event,
            EngagementMetadata evaluated,
            String idempotencyKey,
            AtomicInteger succeeded,
            AtomicInteger deadLettered
    ) {
        Throwable lastException = null;

        for (int attempt = 1; attempt <= maxRetries; attempt++) {
            if (Thread.currentThread().isInterrupted()) {
                Thread.currentThread().interrupt();
                return;
            }

            if (!circuitBreaker.allowRequest()) {
                lastException = new IllegalStateException("Downstream CircuitBreaker is OPEN");
                sleepQuietly(attempt);
                continue;
            }

            boolean permitAcquired = false;
            Instant callStart = Instant.now();
            try {
                permitAcquired = rateLimiter.acquire(Duration.ofMinutes(5));
                if (!permitAcquired) {
                    throw new TimeoutException("Timed out waiting for downstream rate-limiter permit");
                }

                downstreamPort.syncEngagementTemplateState(evaluated, event)
                        .get(downstreamCallTimeout.toMillis(), TimeUnit.MILLISECONDS);

                rateLimiter.recordSuccess();
                circuitBreaker.recordSuccess();
                metricsPort.recordDownstreamSyncDuration(
                        region, Duration.between(callStart, Instant.now()), true);

                idempotencyPort.saveTaskState(new EngagementUpdateTask(
                        idempotencyKey, event.eventId(), evaluated.engagementId(),
                        evaluated.firmId(), region, TaskStatus.COMPLETED, attempt, null, Instant.now()
                ));
                succeeded.incrementAndGet();
                return;

            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception ex) {
                lastException = (ex instanceof ExecutionException && ex.getCause() != null) ? ex.getCause() : ex;
                rateLimiter.recordThrottleOrOverload();
                circuitBreaker.recordFailure();

                metricsPort.recordDownstreamSyncDuration(
                        region, Duration.between(callStart, Instant.now()), false);
                metricsPort.recordRateLimiterThrottle(region, rateLimiter.getCurrentConcurrencyLimit());

                log.warn("Downstream sync failed [engagementId={}, attempt={}/{}, newConcurrencyLimit={}]: {}",
                        evaluated.engagementId(), attempt, maxRetries,
                        rateLimiter.getCurrentConcurrencyLimit(), lastException.getMessage());

                idempotencyPort.saveTaskState(new EngagementUpdateTask(
                        idempotencyKey, event.eventId(), evaluated.engagementId(),
                        evaluated.firmId(), region, TaskStatus.FAILED_RETRYABLE,
                        attempt, lastException.getMessage(), Instant.now()
                ));

                if (attempt < maxRetries) {
                    sleepQuietly(attempt);
                }
            } finally {
                if (permitAcquired) {
                    rateLimiter.release();
                }
            }
        }

        String errorMessage = lastException != null ? lastException.getMessage() : "Unknown downstream error";
        idempotencyPort.saveTaskState(new EngagementUpdateTask(
                idempotencyKey, event.eventId(), evaluated.engagementId(),
                evaluated.firmId(), region, TaskStatus.DEAD_LETTERED,
                maxRetries, errorMessage, Instant.now()
        ));
        metricsPort.recordDeadLetteredTask(region, event.templateId());
        dlqPort.publishToDlq(event, evaluated, "Max retries exhausted (" + maxRetries + ")", lastException);
        deadLettered.incrementAndGet();
    }

    private void sleepQuietly(int attempt) {
        try {
            backoffPolicy.sleepBeforeRetry(attempt);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }
}