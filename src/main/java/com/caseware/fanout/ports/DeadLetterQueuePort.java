package com.caseware.fanout.ports;

import com.caseware.fanout.domain.EngagementMetadata;
import com.caseware.fanout.domain.TemplatePublishEvent;

/**
 * Port for routing unrecoverable or poison-pill engagement tasks to a Dead Letter Queue (SQS DLQ)
 * for alerting and operator replay.
 */
public interface DeadLetterQueuePort {
    void publishToDlq(TemplatePublishEvent event, EngagementMetadata engagement, String reason, Throwable cause);
}