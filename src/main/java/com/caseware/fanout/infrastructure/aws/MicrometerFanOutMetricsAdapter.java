package com.caseware.fanout.infrastructure.aws;

import com.caseware.fanout.domain.DataRegion;
import com.caseware.fanout.ports.FanOutMetricsPort;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import java.time.Duration;
import java.util.Objects;

/**
 * Emits SLO telemetry to Micrometer / Amazon CloudWatch Metrics.
 */
public class MicrometerFanOutMetricsAdapter implements FanOutMetricsPort {

    private final MeterRegistry registry;

    public MicrometerFanOutMetricsAdapter(MeterRegistry registry) {
        this.registry = Objects.requireNonNull(registry);
    }

    @Override
    public void recordIndexUpdateLatency(DataRegion region, String templateId, Duration latency) {
        Timer.builder("fanout.index.update.latency")
                .tag("region", region.name())
                .tag("templateId", templateId)
                .publishPercentileHistogram()
                .register(registry)
                .record(latency);
    }

    @Override
    public void recordDownstreamSyncDuration(DataRegion region, Duration duration, boolean success) {
        Timer.builder("fanout.downstream.sync.duration")
                .tag("region", region.name())
                .tag("outcome", success ? "success" : "failure")
                .register(registry)
                .record(duration);
    }

    @Override
    public void recordRateLimiterThrottle(DataRegion region, int currentConcurrencyLimit) {
        registry.counter("fanout.ratelimiter.throttles", "region", region.name()).increment();
        registry.gauge("fanout.ratelimiter.concurrency.limit",
                io.micrometer.core.instrument.Tags.of("region", region.name()), currentConcurrencyLimit);
    }

    @Override
    public void recordDeadLetteredTask(DataRegion region, String templateId) {
        registry.counter("fanout.dlq.tasks", "region", region.name(), "templateId", templateId).increment();
    }
}