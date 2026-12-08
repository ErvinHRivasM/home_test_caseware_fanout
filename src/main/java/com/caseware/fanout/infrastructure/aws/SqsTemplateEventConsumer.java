package com.caseware.fanout.infrastructure.aws;

import com.caseware.fanout.application.TemplateFanOutOrchestrator;
import com.caseware.fanout.domain.TemplatePublishEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Long-polling regional SQS FIFO consumer running on a dedicated Java 21 Virtual Thread.
 * Processes TemplatePublishEvent messages and deletes them only upon successful fan-out completion.
 */
public class SqsTemplateEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(SqsTemplateEventConsumer.class);

    private final SqsClient sqsClient;
    private final String queueUrl;
    private final TemplateFanOutOrchestrator orchestrator;
    private final ObjectMapper objectMapper;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private ExecutorService pollerExecutor;

    public SqsTemplateEventConsumer(
            SqsClient sqsClient,
            String queueUrl,
            TemplateFanOutOrchestrator orchestrator,
            ObjectMapper objectMapper
    ) {
        this.sqsClient = sqsClient;
        this.queueUrl = queueUrl;
        this.orchestrator = orchestrator;
        this.objectMapper = objectMapper;
    }

    @PostConstruct
    public void start() {
        running.set(true);
        pollerExecutor = Executors.newSingleThreadExecutor(Thread.ofVirtual().name("sqs-fanout-poller-", 0).factory());
        pollerExecutor.submit(this::pollLoop);
        log.info("Started SQS FIFO consumer for queueUrl={}", queueUrl);
    }

    private void pollLoop() {
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                List<Message> messages = sqsClient.receiveMessage(ReceiveMessageRequest.builder()
                        .queueUrl(queueUrl)
                        .maxNumberOfMessages(1)
                        .waitTimeSeconds(20)
                        .build()).messages();

                for (Message msg : messages) {
                    TemplatePublishEvent event = objectMapper.readValue(msg.body(), TemplatePublishEvent.class);
                    orchestrator.processTemplateEvent(event);

                    sqsClient.deleteMessage(DeleteMessageRequest.builder()
                            .queueUrl(queueUrl)
                            .receiptHandle(msg.receiptHandle())
                            .build());
                }
            } catch (Exception e) {
                log.error("Error polling/processing SQS FIFO message; message will become visible again after visibility timeout", e);
                try {
                    Thread.sleep(2000);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    @PreDestroy
    public void stop() {
        running.set(false);
        if (pollerExecutor != null) {
            pollerExecutor.shutdownNow();
        }
    }
}