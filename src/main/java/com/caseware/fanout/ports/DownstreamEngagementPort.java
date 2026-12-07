package com.caseware.fanout.ports;

import com.caseware.fanout.domain.EngagementMetadata;
import com.caseware.fanout.domain.TemplatePublishEvent;

import java.util.concurrent.CompletableFuture;

/**
 * Port representing the downstream Engagement Management Service owned by another team.
 *
 * CRITICAL CONSTRAINT: Invoking this service rehydrates the engagement file in memory
 * (~1 minute per file) and has strictly bounded concurrency/throughput capacity.
 */
public interface DownstreamEngagementPort {

    /**
     * Notifies or synchronizes the downstream engagement service with the evaluated template state.
     * Must be called under strict rate-limiting and circuit-breaker protection.
     */
    CompletableFuture<Void> syncEngagementTemplateState(
            EngagementMetadata metadata,
            TemplatePublishEvent event
    );
}