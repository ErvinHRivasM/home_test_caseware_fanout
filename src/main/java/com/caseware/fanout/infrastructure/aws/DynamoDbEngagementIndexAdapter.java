package com.caseware.fanout.infrastructure.aws;

import com.caseware.fanout.domain.DataRegion;
import com.caseware.fanout.domain.EngagementDecisionRecorded;
import com.caseware.fanout.domain.EngagementMetadata;
import com.caseware.fanout.ports.EngagementIndexPort;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.*;

import java.nio.charset.StandardCharsets;
import java.util.*;

/**
 * Production regional DynamoDB adapter for the lightweight Engagement Metadata Index.
 * Enforces optimistic concurrency using lastAppliedSequence conditional writes.
 */
public class DynamoDbEngagementIndexAdapter implements EngagementIndexPort {

    private static final String GSI_TEMPLATE_NAME = "GSI1-TemplateEngagements";

    private final DynamoDbClient dynamoDb;
    private final String tableName;

    public DynamoDbEngagementIndexAdapter(DynamoDbClient dynamoDb, String tableName) {
        this.dynamoDb = Objects.requireNonNull(dynamoDb);
        this.tableName = Objects.requireNonNull(tableName);
    }

    @Override
    public Page findActiveByTemplateAndRegion(String templateId, DataRegion region, String cursor, int pageSize) {
        QueryRequest.Builder requestBuilder = QueryRequest.builder()
                .tableName(tableName)
                .indexName(GSI_TEMPLATE_NAME)
                .keyConditionExpression("gsi1pk = :pk")
                .filterExpression("#reg = :region")
                .expressionAttributeNames(Map.of("#reg", "region"))
                .expressionAttributeValues(Map.of(
                        ":pk", AttributeValue.fromS("TEMPLATE#" + templateId),
                        ":region", AttributeValue.fromS(region.name())
                ))
                .limit(pageSize);

        if (cursor != null && !cursor.isBlank()) {
            requestBuilder.exclusiveStartKey(decodeCursor(cursor));
        }

        QueryResponse response = dynamoDb.query(requestBuilder.build());
        List<EngagementMetadata> items = response.items().stream()
                .map(this::fromItem)
                .toList();

        String nextCursor = response.hasLastEvaluatedKey() && !response.lastEvaluatedKey().isEmpty()
                ? encodeCursor(response.lastEvaluatedKey())
                : null;

        return new Page(items, nextCursor);
    }

    @Override
    public boolean compareAndSwapMetadata(EngagementMetadata updated) {
        Map<String, AttributeValue> item = toItem(updated);

        PutItemRequest putRequest = PutItemRequest.builder()
                .tableName(tableName)
                .item(item)
                .conditionExpression("attribute_not_exists(pk) OR lastAppliedSequence <= :newSeq")
                .expressionAttributeValues(Map.of(
                        ":newSeq", AttributeValue.fromN(String.valueOf(updated.lastAppliedSequence()))
                ))
                .build();

        try {
            dynamoDb.putItem(putRequest);
            return true;
        } catch (ConditionalCheckFailedException e) {
            return false;
        }
    }

    @Override
    public Optional<EngagementMetadata> findById(String engagementId) {
        GetItemResponse response = dynamoDb.getItem(GetItemRequest.builder()
                .tableName(tableName)
                .key(Map.of(
                        "pk", AttributeValue.fromS("ENG#" + engagementId),
                        "sk", AttributeValue.fromS("META")
                ))
                .consistentRead(true)
                .build());

        if (!response.hasItem() || response.item().isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(fromItem(response.item()));
    }

    @Override
    public boolean applyDecision(EngagementDecisionRecorded decision) {
        String baseVersionValue = decision.decisionType() == EngagementDecisionRecorded.DecisionType.ACCEPTED
                ? decision.version()
                : null;

        StringBuilder updateExpr = new StringBuilder("SET lastAppliedSequence = :seq, lastDecisionAt = :decidedAt");
        Map<String, AttributeValue> exprValues = new HashMap<>();
        exprValues.put(":seq", AttributeValue.fromN(String.valueOf(decision.sequenceNumber())));
        exprValues.put(":decidedAt", AttributeValue.fromS(decision.decidedAt().toString()));
        exprValues.put(":minSeq", AttributeValue.fromN(String.valueOf(decision.sequenceNumber())));

        if (decision.summarySha256() != null && !decision.summarySha256().isBlank()) {
            updateExpr.append(", lastDecisionSummarySha256 = :sha");
            exprValues.put(":sha", AttributeValue.fromS(decision.summarySha256()));
        }

        if (decision.decisionType() == EngagementDecisionRecorded.DecisionType.DECLINED) {
            updateExpr.append(", declinedVersions = list_append(if_not_exists(declinedVersions, :emptyList), :declinedVal)");
            exprValues.put(":emptyList", AttributeValue.fromL(List.of()));
            exprValues.put(":declinedVal", AttributeValue.fromL(List.of(AttributeValue.fromS(decision.version()))));
        } else if (baseVersionValue != null) {
            updateExpr.append(", baseVersion = :baseVer");
            exprValues.put(":baseVer", AttributeValue.fromS(baseVersionValue));
        }

        UpdateItemRequest request = UpdateItemRequest.builder()
                .tableName(tableName)
                .key(Map.of(
                        "pk", AttributeValue.fromS("ENG#" + decision.engagementId()),
                        "sk", AttributeValue.fromS("META")
                ))
                .updateExpression(updateExpr.toString())
                .conditionExpression("attribute_exists(pk) AND lastAppliedSequence <= :minSeq")
                .expressionAttributeValues(exprValues)
                .build();

        try {
            dynamoDb.updateItem(request);
            return true;
        } catch (ConditionalCheckFailedException e) {
            return false;
        }
    }

    private Map<String, AttributeValue> toItem(EngagementMetadata m) {
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("pk", AttributeValue.fromS("ENG#" + m.engagementId()));
        item.put("sk", AttributeValue.fromS("META"));
        item.put("gsi1pk", AttributeValue.fromS("TEMPLATE#" + m.templateId()));
        item.put("gsi1sk", AttributeValue.fromS("ENG#" + m.engagementId()));
        item.put("engagementId", AttributeValue.fromS(m.engagementId()));
        item.put("firmId", AttributeValue.fromS(m.firmId()));
        item.put("region", AttributeValue.fromS(m.region().name()));
        item.put("templateId", AttributeValue.fromS(m.templateId()));
        item.put("baseVersion", AttributeValue.fromS(m.baseVersion()));
        if (m.pendingVersion() != null) {
            item.put("pendingVersion", AttributeValue.fromS(m.pendingVersion()));
        }
        if (m.pendingSummaryId() != null) {
            item.put("pendingSummaryId", AttributeValue.fromS(m.pendingSummaryId()));
        }
        if (!m.declinedVersions().isEmpty()) {
            item.put("declinedVersions", AttributeValue.fromSs(new ArrayList<>(m.declinedVersions())));
        }
        item.put("includesDeclinedChanges", AttributeValue.fromBool(m.includesDeclinedChanges()));
        item.put("lastAppliedSequence", AttributeValue.fromN(String.valueOf(m.lastAppliedSequence())));
        return item;
    }

    private EngagementMetadata fromItem(Map<String, AttributeValue> item) {
        Set<String> declined = item.containsKey("declinedVersions") && item.get("declinedVersions").hasSs()
                ? new HashSet<>(item.get("declinedVersions").ss())
                : Set.of();

        return new EngagementMetadata(
                item.get("engagementId").s(),
                item.get("firmId").s(),
                DataRegion.valueOf(item.get("region").s()),
                item.get("templateId").s(),
                item.get("baseVersion").s(),
                item.containsKey("pendingVersion") ? item.get("pendingVersion").s() : null,
                item.containsKey("pendingSummaryId") ? item.get("pendingSummaryId").s() : null,
                declined,
                item.containsKey("includesDeclinedChanges") && Boolean.TRUE.equals(item.get("includesDeclinedChanges").bool()),
                Long.parseLong(item.get("lastAppliedSequence").n())
        );
    }

    private String encodeCursor(Map<String, AttributeValue> key) {
        String raw = key.get("pk").s() + "|" + key.get("sk").s() + "|" + key.get("gsi1pk").s() + "|" + key.get("gsi1sk").s();
        return Base64.getUrlEncoder().withoutPadding().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
    }

    private Map<String, AttributeValue> decodeCursor(String cursor) {
        String[] parts = new String(Base64.getUrlDecoder().decode(cursor), StandardCharsets.UTF_8).split("\\|");
        return Map.of(
                "pk", AttributeValue.fromS(parts[0]),
                "sk", AttributeValue.fromS(parts[1]),
                "gsi1pk", AttributeValue.fromS(parts[2]),
                "gsi1sk", AttributeValue.fromS(parts[3])
        );
    }
}