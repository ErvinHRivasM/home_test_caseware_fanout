package com.caseware.fanout.infrastructure;

import com.caseware.fanout.domain.DataRegion;
import com.caseware.fanout.ports.FanOutMetricsPort;
import java.time.Duration;

/**
 * Default no-op implementation used in unit tests or minimal local runs.
 */
public class NoOpFanOutMetricsAdapter implements FanOutMetricsPort {

    @Override
    public void recordIndexUpdateLatency(DataRegion region, String templateId, Duration latency) {}

    @Override
    public void recordDownstreamSyncDuration(DataRegion region, Duration duration, boolean success) {}

    @Override
    public void recordRateLimiterThrottle(DataRegion region, int currentConcurrencyLimit) {}

    @Override
    public void recordDeadLetteredTask(DataRegion region, String templateId) {}
}