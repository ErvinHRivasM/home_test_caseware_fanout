package com.caseware.fanout.infrastructure;

import com.caseware.fanout.domain.EngagementMetadata;
import com.caseware.fanout.domain.TemplatePublishEvent;
import com.caseware.fanout.ports.DownstreamEngagementPort;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Simulated adapter representing the legacy downstream Engagement Management Service.
 * Models real-world operational constraints described in the specification:
 * 1. Hard latency constraint (~1 minute per engagement rehydration in production; configurable here).
 * 2. Strict pod capacity ceiling: rejects excess concurrent calls with a capacity-exceeded error
 *    (simulating HTTP 429 / 503 throttling) to validate our AIMD rate limiter and circuit breaker.
 * 3. Optional transient failure injection for chaos/resilience testing.
 */
public class SimulatedDownstreamEngagementAdapter implements DownstreamEngagementPort, AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(SimulatedDownstreamEngagementAdapter.class);

    private final Duration simulatedProcessingLatency;
    private final Semaphore podCapacityCeiling;
    private final double transientFailureRate;
    private final ExecutorService executor;

    /**
     * @param simulatedProcessingLatency Simulated rehydration duration (e.g., Duration.ofMinutes(1) in prod simulation).
     * @param maxConcurrentPodCapacity   Maximum concurrent sessions the downstream service can sustain before throttling.
     * @param transientFailureRate       Probability [0.0, 1.0] of simulated transient 503 errors.
     */
    public SimulatedDownstreamEngagementAdapter(
            Duration simulatedProcessingLatency,
            int maxConcurrentPodCapacity,
            double transientFailureRate
    ) {
        if (maxConcurrentPodCapacity < 1) {
            throw new IllegalArgumentException("maxConcurrentPodCapacity must be >= 1");
        }
        if (transientFailureRate < 0.0 || transientFailureRate > 1.0) {
            throw new IllegalArgumentException("transientFailureRate must be between 0.0 and 1.0");
        }
        this.simulatedProcessingLatency = simulatedProcessingLatency;
        this.podCapacityCeiling = new Semaphore(maxConcurrentPodCapacity);
        this.transientFailureRate = transientFailureRate;
        this.executor = Executors.newVirtualThreadPerTaskExecutor();
    }

    @Override
    public CompletableFuture<Void> syncEngagementTemplateState(
            EngagementMetadata metadata,
            TemplatePublishEvent event
    ) {
        return CompletableFuture.runAsync(() -> {
            // Fail fast if downstream pod pool is saturated (simulates HTTP 429 Too Many Requests)
            if (!podCapacityCeiling.tryAcquire()) {
                throw new DownstreamCapacityExceededException(
                        "Downstream Engagement Service capacity exceeded (HTTP 429) for engagementId="
                                + metadata.engagementId()
                );
            }

            try {
                log.debug("Rehydrating engagement [id={}, region={}, targetVersion={}]",
                        metadata.engagementId(), metadata.region(), metadata.pendingVersion());

                Thread.sleep(simulatedProcessingLatency.toMillis());

                if (transientFailureRate > 0.0 && ThreadLocalRandom.current().nextDouble() < transientFailureRate) {
                    throw new DownstreamTransientException(
                            "Simulated downstream transient pod timeout (HTTP 503) for engagementId="
                                    + metadata.engagementId()
                    );
                }
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted during downstream engagement sync", ie);
            } finally {
                podCapacityCeiling.release();
            }
        }, executor);
    }

    @Override
    public void close() {
        executor.shutdown();
    }

    public static class DownstreamCapacityExceededException extends RuntimeException {
        public DownstreamCapacityExceededException(String message) {
            super(message);
        }
    }

    public static class DownstreamTransientException extends RuntimeException {
        public DownstreamTransientException(String message) {
            super(message);
        }
    }
}