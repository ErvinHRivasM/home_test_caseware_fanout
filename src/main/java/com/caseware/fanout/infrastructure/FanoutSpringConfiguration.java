package com.caseware.fanout.infrastructure;

import com.caseware.fanout.application.AdaptiveTokenBucketLimiter;
import com.caseware.fanout.application.RetryBackoffPolicy;
import com.caseware.fanout.application.SimpleCircuitBreaker;
import com.caseware.fanout.application.TemplateFanOutOrchestrator;
import com.caseware.fanout.domain.DataRegion;
import com.caseware.fanout.ports.DeadLetterQueuePort;
import com.caseware.fanout.ports.DownstreamEngagementPort;
import com.caseware.fanout.ports.EngagementIndexPort;
import com.caseware.fanout.ports.FanOutMetricsPort;
import com.caseware.fanout.ports.IdempotencyStorePort;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;

/**
 * Spring Boot configuration wiring the Regional Template Fan-Out Worker.
 * Each regional deployment sets fanout.region (e.g., EU_CENTRAL, CANADA_CENTRAL, US_EAST)
 * to enforce strict data residency boundaries.
 */
@Configuration
public class FanoutSpringConfiguration {

    @Bean
    public AdaptiveTokenBucketLimiter adaptiveTokenBucketLimiter(
            @Value("${fanout.downstream.initial-concurrency:4}") int initialConcurrency,
            @Value("${fanout.downstream.min-concurrency:1}") int minConcurrency,
            @Value("${fanout.downstream.max-concurrency:8}") int maxConcurrency,
            @Value("${fanout.downstream.max-rpm:60}") int maxRpm
    ) {
        return new AdaptiveTokenBucketLimiter(initialConcurrency, minConcurrency, maxConcurrency, maxRpm);
    }

    @Bean
    public SimpleCircuitBreaker downstreamCircuitBreaker(
            @Value("${fanout.downstream.cb-failure-threshold:5}") int failureThreshold,
            @Value("${fanout.downstream.cb-open-seconds:30}") long openSeconds
    ) {
        return new SimpleCircuitBreaker(failureThreshold, Duration.ofSeconds(openSeconds));
    }

    @Bean
    public RetryBackoffPolicy retryBackoffPolicy(
            @Value("${fanout.retry.base-delay-ms:500}") long baseDelayMs,
            @Value("${fanout.retry.max-delay-seconds:30}") long maxDelaySeconds
    ) {
        return new RetryBackoffPolicy(Duration.ofMillis(baseDelayMs), Duration.ofSeconds(maxDelaySeconds));
    }

    @Bean
    public FanOutMetricsPort fanOutMetricsPort() {
        return new NoOpFanOutMetricsAdapter();
    }

    @Bean
    public TemplateFanOutOrchestrator templateFanOutOrchestrator(
            @Value("${fanout.region}") DataRegion region,
            EngagementIndexPort indexPort,
            DownstreamEngagementPort downstreamPort,
            IdempotencyStorePort idempotencyPort,
            DeadLetterQueuePort dlqPort,
            FanOutMetricsPort metricsPort,
            AdaptiveTokenBucketLimiter rateLimiter,
            SimpleCircuitBreaker circuitBreaker,
            RetryBackoffPolicy backoffPolicy,
            @Value("${fanout.page-size:250}") int pageSize,
            @Value("${fanout.max-retries:4}") int maxRetries,
            @Value("${fanout.lease-ttl-minutes:10}") long leaseTtlMinutes,
            @Value("${fanout.downstream.call-timeout-seconds:120}") long callTimeoutSeconds
    ) {
        return new TemplateFanOutOrchestrator(
                region,
                indexPort,
                downstreamPort,
                idempotencyPort,
                dlqPort,
                metricsPort,
                rateLimiter,
                circuitBreaker,
                backoffPolicy,
                pageSize,
                maxRetries,
                Duration.ofMinutes(leaseTtlMinutes),
                Duration.ofSeconds(callTimeoutSeconds)
        );
    }
}