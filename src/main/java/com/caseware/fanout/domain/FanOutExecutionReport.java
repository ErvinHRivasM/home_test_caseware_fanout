package com.caseware.fanout.domain;

import java.time.Duration;
import java.util.UUID;

/**
 * Operational summary produced after fanning out a template publish event across a region.
 */
public record FanOutExecutionReport(
        UUID eventId,
        String templateId,
        DataRegion region,
        int totalEngagementsScanned,
        int succeededCount,
        int skippedIdempotentCount,
        int deadLetteredCount,
        Duration elapsed
) {}