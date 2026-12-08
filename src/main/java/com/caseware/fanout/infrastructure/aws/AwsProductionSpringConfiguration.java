package com.caseware.fanout.infrastructure.aws;

import com.caseware.fanout.application.TemplateFanOutOrchestrator;
import com.caseware.fanout.domain.DataRegion;
import com.caseware.fanout.ports.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.context.annotation.Profile;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.sqs.SqsClient;

import java.net.URI;
import java.time.Duration;

@Configuration
@Profile("prod")
public class AwsProductionSpringConfiguration {

    @Bean
    public Region awsRegion(@Value("${fanout.region}") DataRegion dataRegion) {
        return Region.of(dataRegion.getAwsRegionCode());
    }

    @Bean
    public DynamoDbClient dynamoDbClient(Region region) {
        return DynamoDbClient.builder().region(region).build();
    }

    @Bean
    public SqsClient sqsClient(Region region) {
        return SqsClient.builder().region(region).build();
    }

    @Bean
    public EngagementIndexPort prodEngagementIndexPort(
            DynamoDbClient dynamoDb,
            @Value("${fanout.aws.dynamodb.index-table}") String indexTable
    ) {
        return new DynamoDbEngagementIndexAdapter(dynamoDb, indexTable);
    }

    @Bean
    public IdempotencyStorePort prodIdempotencyStorePort(
            DynamoDbClient dynamoDb,
            @Value("${fanout.aws.dynamodb.idempotency-table}") String idempotencyTable
    ) {
        return new DynamoDbIdempotencyAdapter(dynamoDb, idempotencyTable);
    }

    @Bean
    public DownstreamEngagementPort prodDownstreamEngagementPort(
            @Value("${fanout.downstream.base-url}") String baseUrl,
            @Value("${fanout.downstream.call-timeout-seconds:120}") long timeoutSeconds,
            ObjectMapper objectMapper
    ) {
        return new HttpDownstreamEngagementAdapter(
                URI.create(baseUrl), objectMapper, Duration.ofSeconds(timeoutSeconds));
    }

    @Bean
    public DeadLetterQueuePort prodDeadLetterQueuePort(
            SqsClient sqsClient,
            @Value("${fanout.aws.sqs.dlq-url}") String dlqUrl,
            ObjectMapper objectMapper
    ) {
        return new SqsDeadLetterQueueAdapter(sqsClient, dlqUrl, objectMapper);
    }

    @Bean
    @Primary
    public FanOutMetricsPort prodFanOutMetricsPort(MeterRegistry meterRegistry) {
        return new MicrometerFanOutMetricsAdapter(meterRegistry);
    }

    @Bean
    public SqsTemplateEventConsumer sqsTemplateEventConsumer(
            SqsClient sqsClient,
            @Value("${fanout.aws.sqs.queue-url}") String queueUrl,
            TemplateFanOutOrchestrator orchestrator,
            ObjectMapper objectMapper
    ) {
        return new SqsTemplateEventConsumer(sqsClient, queueUrl, orchestrator, objectMapper);
    }
}