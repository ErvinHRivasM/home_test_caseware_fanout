package com.caseware.fanout.application;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Computes exponential backoff delays with full jitter to avoid retry synchronization
 * ("thundering herd") against a capacity-constrained downstream service.
 */
public class RetryBackoffPolicy {

    private final Duration baseDelay;
    private final Duration maxDelay;
    private final int maxShiftExponent;

    public RetryBackoffPolicy(Duration baseDelay, Duration maxDelay) {
        if (baseDelay == null || baseDelay.isNegative() || baseDelay.isZero()) {
            throw new IllegalArgumentException("baseDelay must be positive");
        }
        if (maxDelay == null || maxDelay.compareTo(baseDelay) < 0) {
            throw new IllegalArgumentException("maxDelay must be >= baseDelay");
        }
        this.baseDelay = baseDelay;
        this.maxDelay = maxDelay;
        this.maxShiftExponent = 8;
    }

    /**
     * Computes a jittered sleep duration for the given 1-based attempt number.
     */
    public Duration computeDelay(int attempt) {
        int shift = Math.min(Math.max(0, attempt - 1), maxShiftExponent);
        long rawMillis = baseDelay.toMillis() * (1L << shift);
        long cappedMillis = Math.min(rawMillis, maxDelay.toMillis());
        long minMillis = Math.max(1L, cappedMillis / 2);
        long upperExclusive = Math.max(minMillis + 1L, cappedMillis + 1L);
        long jittered = ThreadLocalRandom.current().nextLong(minMillis, upperExclusive);
        return Duration.ofMillis(jittered);
    }

    public void sleepBeforeRetry(int attempt) throws InterruptedException {
        Duration delay = computeDelay(attempt);
        Thread.sleep(delay.toMillis());
    }
}