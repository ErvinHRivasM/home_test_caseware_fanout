package com.caseware.fanout.infrastructure.aws;

import com.caseware.fanout.domain.DataRegion;
import com.caseware.fanout.domain.EngagementUpdateTask;
import com.caseware.fanout.domain.TaskStatus;
import com.caseware.fanout.ports.IdempotencyStorePort;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.*;

import java.time.Duration;
import java.time.Instant;
import java.util.*;

/**
 * Production DynamoDB idempotency store preventing duplicate ~1-minute downstream calls
 * across SQS message redeliveries or worker restarts.
 */
public class DynamoDbIdempotencyAdapter implements IdempotencyStorePort {

    private static final Duration RECORD_RETENTION = Duration.ofDays(30);

    private final DynamoDbClient dynamoDb;
    private final String tableName;

    public DynamoDbIdempotencyAdapter(DynamoDbClient dynamoDb, String tableName) {
        this.dynamoDb = Objects.requireNonNull(dynamoDb);
        this.tableName = Objects.requireNonNull(tableName);
    }

    @Override
    public boolean tryAcquireLease(String idempotencyKey, Duration leaseTtl) {
        Instant now = Instant.now();
        long nowEpoch = now.getEpochSecond();
        long leaseExpiryEpoch = now.plus(leaseTtl).getEpochSecond();
        long recordTtlEpoch = now.plus(RECORD_RETENTION).getEpochSecond();

        Map<String, AttributeValue> item = Map.of(
                "idempotencyKey", AttributeValue.fromS(idempotencyKey),
                "status", AttributeValue.fromS(TaskStatus.IN_PROGRESS.name()),
                "leaseExpiresAt", AttributeValue.fromN(String.valueOf(leaseExpiryEpoch)),
                "ttlEpochSeconds", AttributeValue.fromN(String.valueOf(recordTtlEpoch)),
                "updatedAt", AttributeValue.fromS(now.toString())
        );

        PutItemRequest request = PutItemRequest.builder()
                .tableName(tableName)
                .item(item)
                .conditionExpression(
                        "attribute_not_exists(idempotencyKey) OR (#st <> :completed AND leaseExpiresAt < :now)"
                )
                .expressionAttributeNames(Map.of("#st", "status"))
                .expressionAttributeValues(Map.of(
                        ":completed", AttributeValue.fromS(TaskStatus.COMPLETED.name()),
                        ":now", AttributeValue.fromN(String.valueOf(nowEpoch))
                ))
                .build();

        try {
            dynamoDb.putItem(request);
            return true;
        } catch (ConditionalCheckFailedException e) {
            return false;
        }
    }

    @Override
    public void saveTaskState(EngagementUpdateTask task) {
        long recordTtlEpoch = Instant.now().plus(RECORD_RETENTION).getEpochSecond();
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("idempotencyKey", AttributeValue.fromS(task.idempotencyKey()));
        item.put("eventId", AttributeValue.fromS(task.eventId().toString()));
        item.put("engagementId", AttributeValue.fromS(task.engagementId()));
        item.put("firmId", AttributeValue.fromS(task.firmId()));
        item.put("region", AttributeValue.fromS(task.region().name()));
        item.put("status", AttributeValue.fromS(task.status().name()));
        item.put("attemptCount", AttributeValue.fromN(String.valueOf(task.attemptCount())));
        item.put("ttlEpochSeconds", AttributeValue.fromN(String.valueOf(recordTtlEpoch)));
        item.put("updatedAt", AttributeValue.fromS(task.updatedAt().toString()));
        if (task.lastError() != null) {
            item.put("lastError", AttributeValue.fromS(task.lastError()));
        }

        dynamoDb.putItem(PutItemRequest.builder()
                .tableName(tableName)
                .item(item)
                .build());
    }

    @Override
    public Optional<EngagementUpdateTask> findTask(String idempotencyKey) {
        GetItemResponse response = dynamoDb.getItem(GetItemRequest.builder()
                .tableName(tableName)
                .key(Map.of("idempotencyKey", AttributeValue.fromS(idempotencyKey)))
                .consistentRead(true)
                .build());

        if (!response.hasItem() || response.item().isEmpty() || !response.item().containsKey("eventId")) {
            return Optional.empty();
        }
        Map<String, AttributeValue> item = response.item();
        return Optional.of(new EngagementUpdateTask(
                item.get("idempotencyKey").s(),
                UUID.fromString(item.get("eventId").s()),
                item.get("engagementId").s(),
                item.get("firmId").s(),
                DataRegion.valueOf(item.get("region").s()),
                TaskStatus.valueOf(item.get("status").s()),
                Integer.parseInt(item.get("attemptCount").n()),
                item.containsKey("lastError") ? item.get("lastError").s() : null,
                Instant.parse(item.get("updatedAt").s())
        ));
    }

    @Override
    public void releaseLease(String idempotencyKey) {
        dynamoDb.deleteItem(DeleteItemRequest.builder()
                .tableName(tableName)
                .key(Map.of("idempotencyKey", AttributeValue.fromS(idempotencyKey)))
                .build());
    }
}