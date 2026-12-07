package com.caseware.fanout.ports;

import com.caseware.fanout.domain.DataRegion;
import java.time.Duration;

/**
 * Port for emitting operational and SLO telemetry without coupling application code
 * to a specific metrics SDK (Micrometer, AWS CloudWatch EMF, OpenTelemetry).
 */
public interface FanOutMetricsPort {

    void recordIndexUpdateLatency(DataRegion region, String templateId, Duration latency);

    void recordDownstreamSyncDuration(DataRegion region, Duration duration, boolean success);

    void recordRateLimiterThrottle(DataRegion region, int currentConcurrencyLimit);

    void recordDeadLetteredTask(DataRegion region, String templateId);
}