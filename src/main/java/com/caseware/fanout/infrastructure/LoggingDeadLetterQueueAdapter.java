package com.caseware.fanout.infrastructure;

import com.caseware.fanout.domain.EngagementMetadata;
import com.caseware.fanout.domain.TemplatePublishEvent;
import com.caseware.fanout.ports.DeadLetterQueuePort;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Infrastructure adapter for publishing unrecoverable engagement fan-out tasks to a Dead Letter Queue.
 * In AWS production, this wraps Amazon SQS SendMessage to the regional DLQ with structured attributes
 * for CloudWatch alarm triggers and operator replay tooling.
 */
public class LoggingDeadLetterQueueAdapter implements DeadLetterQueuePort {

    private static final Logger log = LoggerFactory.getLogger(LoggingDeadLetterQueueAdapter.class);

    @Override
    public void publishToDlq(
            TemplatePublishEvent event,
            EngagementMetadata engagement,
            String reason,
            Throwable cause
    ) {
        log.error(
                "DLQ_ROUTED [region={}, eventId={}, templateId={}, targetVersion={}, engagementId={}, firmId={}, reason={}]",
                engagement.region(),
                event.eventId(),
                event.templateId(),
                event.targetVersion(),
                engagement.engagementId(),
                engagement.firmId(),
                reason,
                cause
        );
    }
}
