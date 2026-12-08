package com.caseware.fanout.infrastructure.aws;

import com.caseware.fanout.domain.EngagementMetadata;
import com.caseware.fanout.domain.TemplatePublishEvent;
import com.caseware.fanout.ports.DeadLetterQueuePort;
import com.fasterxml.jackson.databind.ObjectMapper;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;

/**
 * Publishes unrecoverable engagement fan-out tasks to the regional SQS Dead Letter Queue.
 */
public class SqsDeadLetterQueueAdapter implements DeadLetterQueuePort {

    private final SqsClient sqsClient;
    private final String dlqUrl;
    private final ObjectMapper objectMapper;

    public SqsDeadLetterQueueAdapter(SqsClient sqsClient, String dlqUrl, ObjectMapper objectMapper) {
        this.sqsClient = Objects.requireNonNull(sqsClient);
        this.dlqUrl = Objects.requireNonNull(dlqUrl);
        this.objectMapper = Objects.requireNonNull(objectMapper);
    }

    @Override
    public void publishToDlq(TemplatePublishEvent event, EngagementMetadata engagement, String reason, Throwable cause) {
        try {
            String body = objectMapper.writeValueAsString(Map.of(
                    "eventId", event.eventId().toString(),
                    "templateId", event.templateId(),
                    "targetVersion", event.targetVersion(),
                    "engagementId", engagement.engagementId(),
                    "firmId", engagement.firmId(),
                    "region", engagement.region().name(),
                    "reason", reason,
                    "errorClass", cause != null ? cause.getClass().getName() : "Unknown",
                    "failedAt", Instant.now().toString()
            ));

            sqsClient.sendMessage(SendMessageRequest.builder()
                    .queueUrl(dlqUrl)
                    .messageBody(body)
                    .build());
        } catch (Exception e) {
            throw new IllegalStateException("Critical failure publishing to regional DLQ for engagementId=" + engagement.engagementId(), e);
        }
    }
}