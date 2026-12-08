package com.caseware.fanout.infrastructure.aws;

import com.caseware.fanout.domain.EngagementMetadata;
import com.caseware.fanout.domain.TemplatePublishEvent;
import com.caseware.fanout.ports.DownstreamEngagementPort;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;

/**
 * Production HTTP client communicating with the legacy regional Engagement Management Service.
 * Uses Java 21 Virtual Threads executor so ~1-minute blocking I/O does not pin OS threads.
 */
public class HttpDownstreamEngagementAdapter implements DownstreamEngagementPort {

    private final HttpClient httpClient;
    private final URI baseUri;
    private final ObjectMapper objectMapper;
    private final Duration requestTimeout;

    public HttpDownstreamEngagementAdapter(URI baseUri, ObjectMapper objectMapper, Duration requestTimeout) {
        this.baseUri = Objects.requireNonNull(baseUri);
        this.objectMapper = Objects.requireNonNull(objectMapper);
        this.requestTimeout = Objects.requireNonNull(requestTimeout);
        this.httpClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_2)
                .connectTimeout(Duration.ofSeconds(10))
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .build();
    }

    @Override
    public CompletableFuture<Void> syncEngagementTemplateState(
            EngagementMetadata metadata,
            TemplatePublishEvent event
    ) {
        try {
            String payload = objectMapper.writeValueAsString(Map.of(
                    "eventId", event.eventId().toString(),
                    "engagementId", metadata.engagementId(),
                    "firmId", metadata.firmId(),
                    "templateId", metadata.templateId(),
                    "baseVersion", metadata.baseVersion(),
                    "pendingVersion", metadata.pendingVersion() == null ? "" : metadata.pendingVersion(),
                    "summaryId", metadata.pendingSummaryId() == null ? "" : metadata.pendingSummaryId(),
                    "includesDeclinedChanges", metadata.includesDeclinedChanges(),
                    "sequenceNumber", event.sequenceNumber()
            ));

            URI endpoint = baseUri.resolve("/internal/v1/engagements/" + metadata.engagementId() + "/template-state");
            HttpRequest request = HttpRequest.newBuilder(endpoint)
                    .timeout(requestTimeout)
                    .header("Content-Type", "application/json")
                    .header("Idempotency-Key", event.eventId() + ":" + metadata.engagementId())
                    .header("X-Data-Region", metadata.region().name())
                    .POST(HttpRequest.BodyPublishers.ofString(payload))
                    .build();

            return httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                    .thenAccept(response -> {
                        int status = response.statusCode();
                        if (status >= 200 && status < 300) {
                            return;
                        }
                        if (status == 429 || status == 408 || status >= 500) {
                            throw new RuntimeException(
                                    "Transient downstream error HTTP " + status + ": " + response.body());
                        }
                        throw new DownstreamNonRetryableException(
                                status,
                                "Non-retryable downstream error HTTP " + status + ": " + response.body());
                    });
        } catch (Exception e) {
            return CompletableFuture.failedFuture(e);
        }
    }
}