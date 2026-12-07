package com.caseware.fanout.application;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Thread-safe, AIMD (Additive Increase, Multiplicative Decrease) rate & concurrency limiter.
 *
 * Protects the downstream Engagement Service (which takes ~1 minute per engagement and has
 * limited pod capacity) from being overwhelmed during a 40,000-engagement fan-out spike.
 * Designed to block Virtual Threads cleanly without pinning carrier OS threads.
 */
public class AdaptiveTokenBucketLimiter {

    private final int minConcurrency;
    private final int maxConcurrency;
    private final AtomicInteger currentLimit;
    private final Semaphore concurrencySemaphore;
    private final long minIntervalNanos;
    private final AtomicLong nextAllowedTimeNanos;

    public AdaptiveTokenBucketLimiter(int initialConcurrency, int minConcurrency, int maxConcurrency, int maxRequestsPerMinute) {
        if (minConcurrency < 1 || initialConcurrency < minConcurrency || maxConcurrency < initialConcurrency) {
            throw new IllegalArgumentException("Invalid concurrency bounds");
        }
        if (maxRequestsPerMinute < 1) {
            throw new IllegalArgumentException("maxRequestsPerMinute must be >= 1");
        }
        this.minConcurrency = minConcurrency;
        this.maxConcurrency = maxConcurrency;
        this.currentLimit = new AtomicInteger(initialConcurrency);
        this.concurrencySemaphore = new Semaphore(initialConcurrency, true);
        this.minIntervalNanos = TimeUnit.MINUTES.toNanos(1) / maxRequestsPerMinute;
        this.nextAllowedTimeNanos = new AtomicLong(System.nanoTime());
    }

    /**
     * Acquires both a dispatch rate slot and an in-flight concurrency permit.
     * Safe to call on Java 21 Virtual Threads.
     */
    public boolean acquire(Duration timeout) throws InterruptedException {
        Instant deadline = Instant.now().plus(timeout);

        // 1. Enforce smooth dispatch pacing (Token Bucket interval)
        while (true) {
            long now = System.nanoTime();
            long next = nextAllowedTimeNanos.get();
            if (now >= next) {
                if (nextAllowedTimeNanos.compareAndSet(next, now + minIntervalNanos)) {
                    break;
                }
            } else {
                long remainingTimeoutNanos = Duration.between(Instant.now(), deadline).toNanos();
                if (remainingTimeoutNanos <= 0) {
                    return false;
                }
                long sleepNanos = Math.min(next - now, remainingTimeoutNanos);
                TimeUnit.NANOSECONDS.sleep(sleepNanos);
            }
        }

        // 2. Enforce maximum concurrent in-flight downstream calls
        long remainingMillis = Math.max(1, Duration.between(Instant.now(), deadline).toMillis());
        return concurrencySemaphore.tryAcquire(remainingMillis, TimeUnit.MILLISECONDS);
    }

    public void release() {
        concurrencySemaphore.release();
    }

    /**
     * Additive Increase: Slowly restores downstream concurrency when calls succeed healthy.
     */
    public synchronized void recordSuccess() {
        int current = currentLimit.get();
        if (current < maxConcurrency) {
            currentLimit.incrementAndGet();
            concurrencySemaphore.release();
        }
    }

    /**
     * Multiplicative Decrease: Halves allowed concurrency immediately when downstream signals
     * throttling (HTTP 429 / 503) or latency degradation.
     */
    public synchronized void recordThrottleOrOverload() {
        int current = currentLimit.get();
        int target = Math.max(minConcurrency, current / 2);
        int permitsToDrain = current - target;
        if (permitsToDrain > 0) {
            int drained = concurrencySemaphore.drainPermits();
            int restore = Math.max(0, drained - permitsToDrain);
            if (restore > 0) {
                concurrencySemaphore.release(restore);
            }
            currentLimit.set(target);
        }
    }

    public int getCurrentConcurrencyLimit() {
        return currentLimit.get();
    }
}