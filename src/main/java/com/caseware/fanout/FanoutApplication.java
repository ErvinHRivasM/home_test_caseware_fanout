//package com.caseware.fanout;
//
//import org.springframework.boot.SpringApplication;
//import org.springframework.boot.autoconfigure.SpringBootApplication;
//
//@SpringBootApplication
//public class FanoutApplication {
//
//	public static void main(String[] args) {
//		SpringApplication.run(FanoutApplication.class, args);
//	}
//
//}

package com.caseware.fanout;

import com.caseware.fanout.application.TemplateFanOutOrchestrator;
import com.caseware.fanout.domain.*;
import com.caseware.fanout.infrastructure.*;
import com.caseware.fanout.ports.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.*;

import java.time.Duration;
import java.time.Instant;
import java.util.Set;
import java.util.UUID;

@SpringBootApplication
public class FanoutApplication {

	private static final Logger log = LoggerFactory.getLogger(FanoutApplication.class);

	public static void main(String[] args) {
		SpringApplication.run(FanoutApplication.class, args);
	}

	/**
	 * Local profile beans providing in-memory adapters and simulated downstream latency/capacity.
	 * In production (profile: prod), replace these with AWS DynamoDB, SQS DLQ, and HTTP/gRPC adapters.
	 */
	@Bean
	@Profile("local")
	public EngagementIndexPort localEngagementIndexPort() {
		return new InMemoryEngagementIndexAdapter();
	}

	@Bean
	@Profile("local")
	public IdempotencyStorePort localIdempotencyStorePort() {
		return new InMemoryIdempotencyAdapter();
	}

	@Bean
	@Profile("local")
	public DeadLetterQueuePort localDeadLetterQueuePort() {
		return new LoggingDeadLetterQueueAdapter();
	}

	@Bean(destroyMethod = "close")
	@Profile("local")
	public DownstreamEngagementPort localDownstreamEngagementPort() {
		// Simulates 150ms processing latency, max 5 concurrent pods, and 5% transient failures
		return new SimulatedDownstreamEngagementAdapter(Duration.ofMillis(150), 5, 0.05);
	}

	/**
	 * Seeds initial sample engagements on startup when running with --spring.profiles.active=local.
	 */
	@Bean
	@Profile("local")
	public CommandLineRunner seedLocalData(EngagementIndexPort indexPort) {
		return args -> {
			if (indexPort instanceof InMemoryEngagementIndexAdapter inMemory) {
				for (int i = 1; i <= 30; i++) {
					inMemory.seed(new EngagementMetadata(
							"eng-eu-" + i,
							i <= 20 ? "firm-big-four-eu" : "firm-boutique-eu",
							DataRegion.EU_CENTRAL,
							"IFRS-AUDIT-2026",
							"2026.1.0",
							null,
							null,
							i % 10 == 0 ? Set.of("2026.1.1") : Set.of(),
							false,
							1L
					));
				}
				log.info("Seeded 30 sample EU_CENTRAL engagements into local Metadata Index.");
			}
		};
	}

	/**
	 * Local REST controller to trigger template publish/withdrawal fan-outs interactively.
	 */
	@RestController
	@RequestMapping("/api/v1/local")
	@Profile("local")
	public static class LocalSimulationController {

		private final TemplateFanOutOrchestrator orchestrator;

		public LocalSimulationController(TemplateFanOutOrchestrator orchestrator) {
			this.orchestrator = orchestrator;
		}

		@PostMapping("/simulate-publish")
		public FanOutExecutionReport simulatePublish(
				@RequestParam(defaultValue = "IFRS-AUDIT-2026") String templateId,
				@RequestParam(defaultValue = "2026.2.0") String targetVersion,
				@RequestParam(defaultValue = "PUBLISHED") PublishEventType eventType,
				@RequestParam(defaultValue = "2") long sequenceNumber
		) {
			TemplatePublishEvent event = new TemplatePublishEvent(
					UUID.randomUUID(),
					templateId,
					targetVersion,
					"2026.1.2",
					Set.of("2026.1.0", "2026.1.1", "2026.1.2"),
					"sha256-summary-" + targetVersion,
					eventType,
					sequenceNumber,
					Instant.now()
			);
			return orchestrator.processTemplateEvent(event);
		}
	}
}