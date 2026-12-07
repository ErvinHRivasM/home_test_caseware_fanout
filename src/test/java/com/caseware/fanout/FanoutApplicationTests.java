package com.caseware.fanout;

import com.caseware.fanout.application.*;
import com.caseware.fanout.domain.*;
import com.caseware.fanout.infrastructure.*;
import com.caseware.fanout.ports.DeadLetterQueuePort;
import com.caseware.fanout.ports.DownstreamEngagementPort;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class FanoutApplicationTests {

	private InMemoryEngagementIndexAdapter indexAdapter;
	private InMemoryIdempotencyAdapter idempotencyAdapter;
	private List<String> dlqRecords;
	private DeadLetterQueuePort dlqPort;

	@BeforeEach
	void setUp() {
		indexAdapter = new InMemoryEngagementIndexAdapter();
		idempotencyAdapter = new InMemoryIdempotencyAdapter();
		dlqRecords = Collections.synchronizedList(new ArrayList<>());
		dlqPort = (event, eng, reason, cause) -> dlqRecords.add(eng.engagementId() + ":" + reason);
	}

	@Test
	void shouldEnforceBoundedConcurrencyAndDataResidencyAcrossLargeFanOut() {
		// Seed 25 engagements in EU_CENTRAL and 10 in CANADA_CENTRAL
		for (int i = 0; i < 25; i++) {
			indexAdapter.seed(new EngagementMetadata(
					"eng-eu-" + i, "firm-large", DataRegion.EU_CENTRAL,
					"AUDIT-IFRS", "v1", null, null, Set.of(), false, 1L));
		}
		for (int i = 0; i < 10; i++) {
			indexAdapter.seed(new EngagementMetadata(
					"eng-ca-" + i, "firm-ca", DataRegion.CANADA_CENTRAL,
					"AUDIT-IFRS", "v1", null, null, Set.of(), false, 1L));
		}

		AtomicInteger currentInFlight = new AtomicInteger(0);
		AtomicInteger maxObservedInFlight = new AtomicInteger(0);
		int maxAllowedConcurrency = 4;

		DownstreamEngagementPort downstream = (meta, event) -> CompletableFuture.runAsync(() -> {
			int active = currentInFlight.incrementAndGet();
			maxObservedInFlight.accumulateAndGet(active, Math::max);
			try {
				Thread.sleep(25); // Simulate downstream work
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			} finally {
				currentInFlight.decrementAndGet();
			}
		});

		AdaptiveTokenBucketLimiter limiter = new AdaptiveTokenBucketLimiter(
				maxAllowedConcurrency, 1, maxAllowedConcurrency, 6000);
		SimpleCircuitBreaker cb = new SimpleCircuitBreaker(10, Duration.ofSeconds(5));

//        TemplateFanOutOrchestrator orchestrator = new TemplateFanOutOrchestrator(
//                DataRegion.EU_CENTRAL, indexAdapter, downstream, idempotencyAdapter, dlqPort,
//                limiter, cb, 10, 3, Duration.ofMillis(10), Duration.ofMinutes(5), Duration.ofSeconds(5)
//        );
		TemplateFanOutOrchestrator orchestrator = new TemplateFanOutOrchestrator(
				DataRegion.EU_CENTRAL,
				indexAdapter,
				downstream,
				idempotencyAdapter,
				dlqPort,
				new NoOpFanOutMetricsAdapter(),
				limiter,
				cb,
				new RetryBackoffPolicy(Duration.ofMillis(10), Duration.ofMillis(100)),
				10,
				3,
				Duration.ofMinutes(5),
				Duration.ofSeconds(5)
		);

		TemplatePublishEvent event = new TemplatePublishEvent(
				UUID.randomUUID(), "AUDIT-IFRS", "v2", "v1", Set.of("v1"),
				"sum-v1-v2", PublishEventType.PUBLISHED, 2L, Instant.now()
		);

		FanOutExecutionReport report = orchestrator.processTemplateEvent(event);

		// 1. Only EU engagements were processed (strict residency isolation)
		assertEquals(25, report.totalEngagementsScanned());
		assertEquals(25, report.succeededCount());
		assertEquals(0, report.deadLetteredCount());

		// 2. Concurrency never exceeded downstream capacity limit
		assertTrue(maxObservedInFlight.get() <= maxAllowedConcurrency,
				"Observed concurrency " + maxObservedInFlight.get() + " exceeded max " + maxAllowedConcurrency);

		// 3. Canada engagement remained untouched by EU worker
		assertNull(indexAdapter.findById("eng-ca-0").orElseThrow().pendingVersion());
	}

	@Test
	void shouldHandleDeclinedAncestorVersionsAndWithdrawalCorrectly() {
		// Engagement is at v4, previously declined v5
		indexAdapter.seed(new EngagementMetadata(
				"eng-1", "firm-1", DataRegion.US_EAST,
				"TAX-US", "v4", null, null, Set.of("v5"), false, 1L));

		AtomicInteger downstreamCalls = new AtomicInteger(0);
		DownstreamEngagementPort downstream = (meta, event) -> {
			downstreamCalls.incrementAndGet();
			return CompletableFuture.completedFuture(null);
		};

//        TemplateFanOutOrchestrator orchestrator = new TemplateFanOutOrchestrator(
//                DataRegion.US_EAST, indexAdapter, downstream, idempotencyAdapter, dlqPort,
//                new AdaptiveTokenBucketLimiter(2, 1, 2, 600),
//                new SimpleCircuitBreaker(5, Duration.ofSeconds(5)),
//                10, 2, Duration.ofMillis(5), Duration.ofMinutes(5), Duration.ofSeconds(2)
//        );
		TemplateFanOutOrchestrator orchestrator = new TemplateFanOutOrchestrator(
				DataRegion.US_EAST,
				indexAdapter,
				downstream,
				idempotencyAdapter,
				dlqPort,
				new NoOpFanOutMetricsAdapter(),
				new AdaptiveTokenBucketLimiter(2, 1, 2, 600),
				new SimpleCircuitBreaker(5, Duration.ofSeconds(5)),
				new RetryBackoffPolicy(Duration.ofMillis(10), Duration.ofMillis(100)),
				10,
				3,
				Duration.ofMinutes(5),
				Duration.ofSeconds(5)
		);

		// Publish v7 whose ancestors include v4, v5 (declined), and v6
		TemplatePublishEvent publishV7 = new TemplatePublishEvent(
				UUID.randomUUID(), "TAX-US", "v7", "v6", Set.of("v4", "v5", "v6"),
				"sum-v4-v7", PublishEventType.PUBLISHED, 2L, Instant.now()
		);

		orchestrator.processTemplateEvent(publishV7);

		EngagementMetadata afterV7 = indexAdapter.findById("eng-1").orElseThrow();
		assertEquals("v7", afterV7.pendingVersion());
		assertTrue(afterV7.includesDeclinedChanges(), "Should flag that v7 includes previously declined v5");
		assertEquals(1, downstreamCalls.get());

		// Re-delivering exact same event must be idempotent (0 additional downstream calls)
		FanOutExecutionReport duplicateReport = orchestrator.processTemplateEvent(publishV7);
		assertEquals(1, duplicateReport.skippedIdempotentCount());
		assertEquals(1, downstreamCalls.get());

		// Now withdraw v7 -> should revert pending update back to v6
		TemplatePublishEvent withdrawV7 = new TemplatePublishEvent(
				UUID.randomUUID(), "TAX-US", "v7", "v6", Set.of("v4", "v5", "v6"),
				"sum-v4-v6", PublishEventType.WITHDRAWN, 3L, Instant.now()
		);
		orchestrator.processTemplateEvent(withdrawV7);

		EngagementMetadata afterWithdraw = indexAdapter.findById("eng-1").orElseThrow();
		assertEquals("v6", afterWithdraw.pendingVersion());
		assertTrue(afterWithdraw.includesDeclinedChanges());
	}

	@Test
	void shouldRouteToDeadLetterQueueAfterExhaustingRetries() {
		indexAdapter.seed(new EngagementMetadata(
				"eng-poison", "firm-1", DataRegion.US_EAST,
				"AUDIT-US", "v1", null, null, Set.of(), false, 1L));

		DownstreamEngagementPort failingDownstream = (meta, event) ->
				CompletableFuture.failedFuture(new RuntimeException("Downstream pod OOM / 503"));

//        TemplateFanOutOrchestrator orchestrator = new TemplateFanOutOrchestrator(
//                DataRegion.US_EAST, indexAdapter, failingDownstream, idempotencyAdapter, dlqPort,
//                new AdaptiveTokenBucketLimiter(2, 1, 2, 600),
//                new SimpleCircuitBreaker(10, Duration.ofSeconds(1)),
//                10, 3, Duration.ofMillis(5), Duration.ofMinutes(5), Duration.ofSeconds(1)
//        );
		TemplateFanOutOrchestrator orchestrator = new TemplateFanOutOrchestrator(
				DataRegion.US_EAST,
				indexAdapter,
				failingDownstream,
				idempotencyAdapter,
				dlqPort,
				new NoOpFanOutMetricsAdapter(),
				new AdaptiveTokenBucketLimiter(2, 1, 2, 600),
				new SimpleCircuitBreaker(10, Duration.ofSeconds(1)),
				new RetryBackoffPolicy(Duration.ofMillis(10), Duration.ofMillis(100)),
				10,
				3,
				Duration.ofMinutes(5),
				Duration.ofSeconds(5)
		);


		TemplatePublishEvent event = new TemplatePublishEvent(
				UUID.randomUUID(), "AUDIT-US", "v2", "v1", Set.of("v1"),
				"sum-v1-v2", PublishEventType.PUBLISHED, 2L, Instant.now()
		);

		FanOutExecutionReport report = orchestrator.processTemplateEvent(event);

		assertEquals(0, report.succeededCount());
		assertEquals(1, report.deadLetteredCount());
		assertEquals(1, dlqRecords.size());
		// Crucially, the fast Metadata Index was STILL updated so UI visibility is not blocked!
		assertEquals("v2", indexAdapter.findById("eng-poison").orElseThrow().pendingVersion());
	}
}