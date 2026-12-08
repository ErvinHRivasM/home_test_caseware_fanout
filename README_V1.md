# Template Publish Fan-Out Worker (Java 21 & Spring Boot 3.3)

A resilient, region-isolated fan-out worker built with **Java 21 (Virtual Threads)** and **Spring Boot 3.3**. It propagates `Product Template` publish and withdrawal events across active customer `Engagement Files` (~800,000 engagements across ~4,000 firms, skewed up to ~40,000 engagements per firm) while protecting a capacity-constrained downstream service (~1 minute per engagement rehydration).

---

## 1. Alignment with Core Requirements & Architecture

* **Two-Phase State Propagation (Immediate UI Visibility vs. Bounded Downstream Sync):**
   * **Phase 1 (Fast Metadata Index):** Evaluates template DAG rules and performs an optimistic Compare-And-Swap (`compareAndSwapMetadata`) against the regional `EngagementMetadata` index first. Practitioners see pending update badges and pre-computed human-readable diff summaries within seconds of publication—without waiting for the ~1-minute legacy workpaper rehydration.
   * **Phase 2 (Capacity-Protected Downstream Sync):** Drains downstream synchronization calls asynchronously under strict concurrency, rate-limiting, and circuit-breaker controls.
* **Non-Linear Template Version DAG (`VersionDagResolver`):**
   * Evaluates transitive ancestor sets, accumulated updates (e.g., jumping from `v4` to `v7` while flagging that `v7` transitively includes previously declined `v5`), monotonic `sequenceNumber` ordering for out-of-order events, and post-publish withdrawals (`WITHDRAWN` events reverting to the nearest valid fallback version).
* **Downstream Capacity Protection (`AdaptiveTokenBucketLimiter` & `SimpleCircuitBreaker`):**
   * Combines nanosecond dispatch pacing with an **AIMD (Additive Increase, Multiplicative Decrease)** semaphore. If the ~1-minute downstream service signals throttling or saturation (`HTTP 429 / 503`), in-flight concurrency is immediately halved and recovers linearly upon healthy responses.
* **Concurrency, Idempotency & Failure Recovery:**
   * Uses **Java 21 Virtual Threads** (`Executors.newVirtualThreadPerTaskExecutor()`) with cursor-based pagination (`pageSize`) to stream large fan-outs (40,000+ engagements) in bounded memory without pinning OS threads.
   * Prevents duplicate ~1-minute downstream invocations on message redelivery via distributed execution leases (`IdempotencyStorePort` keyed by `eventId:engagementId`), exponential backoff with full jitter (`RetryBackoffPolicy`), and Dead Letter Queue routing (`DeadLetterQueuePort`).
* **Strict Data Residency Isolation (`DataRegion`):**
   * Each worker deployment is bound to a single jurisdiction (`EU_CENTRAL`, `CANADA_CENTRAL`, `US_EAST`) via `fanout.region`, ensuring customer engagement identifiers and metadata never cross regional boundaries.

---

## 2. Key Implementation Tradeoffs

1. **Java 21 Virtual Threads + AIMD Semaphore vs. Reactive Streams (WebFlux/Project Reactor)**
   * **Tradeoff:** Chose imperative code running on Java 21 Virtual Threads paired with an explicit `AdaptiveTokenBucketLimiter` instead of reactive pipelines.
   * **Rationale:** Virtual threads allow tens of thousands of queued engagement tasks to block cleanly on rate-limiter permits without allocating OS platform threads, while preserving readable stack traces, straightforward `try/finally` permit release, and simpler debugging under partial failure.
2. **Optimistic CAS on Metadata Index Before Downstream Invocation**
   * **Tradeoff:** The regional metadata index reflects the pending update slightly before the legacy downstream service finishes its ~1-minute synchronization.
   * **Rationale:** Satisfies product visibility SLOs (`p95 < 10s`) even during a 40,000-engagement firm spike. If a newer template event supersedes an older one mid-flight, `compareAndSwapMetadata` rejects the stale write and skips redundant downstream work.
3. **In-Memory AIMD Limiter per Regional Worker Instance**
   * **Tradeoff:** Rate-limiting state is maintained in-memory per worker pod rather than in a centralized distributed store (e.g., Redis).
   * **Rationale:** With ~40 templates updating roughly once per week (~173 publishes/month), 1–2 worker instances per region handle total load with zero external lock latency. If horizontal scaling grows significantly in the future, `AdaptiveTokenBucketLimiter` can be backed by a distributed token bucket.
4. **Profile-Based Infrastructure Wiring (`local` vs. Production Adapters)**
   * **Tradeoff:** Core domain and orchestration logic depend strictly on hexagonal ports (`EngagementIndexPort`, `DownstreamEngagementPort`, `IdempotencyStorePort`, `DeadLetterQueuePort`, `FanOutMetricsPort`).
   * **Rationale:** Enables deterministic, sub-second JUnit 5 tests and interactive local simulation (`--spring.profiles.active=local`) with `SimulatedDownstreamEngagementAdapter` while keeping production AWS adapters (DynamoDB, SQS FIFO, CloudWatch) cleanly decoupled.

---

## 3. Project Structure

```text
fanout/
├── pom.xml
├── README.md
└── src/
    ├── main/
    │   ├── java/com/caseware/fanout/
    │   │   ├── FanOutWorkerApplication.java              # Spring Boot entry point + local simulation profile
    │   │   ├── domain/
    │   │   │   ├── DataRegion.java                       # EU_CENTRAL, CANADA_CENTRAL, US_EAST residency enum
    │   │   │   ├── EngagementMetadata.java               # Lightweight regional engagement state projection
    │   │   │   ├── EngagementUpdateTask.java             # Idempotency & retry tracking record
    │   │   │   ├── FanOutExecutionReport.java            # Operational summary returned per fan-out run
    │   │   │   ├── PublishEventType.java                 # PUBLISHED | WITHDRAWN lifecycle types
    │   │   │   ├── TaskStatus.java                       # IN_PROGRESS | COMPLETED | FAILED_RETRYABLE | DEAD_LETTERED
    │   │   │   ├── TemplatePublishEvent.java             # Immutable template event with DAG ancestor metadata
    │   │   │   └── VersionDagResolver.java               # Non-linear DAG, decline pinning & withdrawal rules
    │   │   ├── ports/
    │   │   │   ├── DeadLetterQueuePort.java              # Contract for routing unrecoverable tasks to DLQ
    │   │   │   ├── DownstreamEngagementPort.java         # Contract for the ~1-min downstream engagement service
    │   │   │   ├── EngagementIndexPort.java              # Contract for paginated queries & optimistic CAS updates
    │   │   │   ├── FanOutMetricsPort.java                # SLO telemetry & rate-limiter metrics contract
    │   │   │   └── IdempotencyStorePort.java             # Distributed lease & task deduplication contract
    │   │   ├── application/
    │   │   │   ├── AdaptiveTokenBucketLimiter.java       # Thread-safe AIMD concurrency & RPM rate limiter
    │   │   │   ├── RetryBackoffPolicy.java               # Exponential backoff with full jitter
    │   │   │   ├── SimpleCircuitBreaker.java             # Lock-free CLOSED / OPEN / HALF_OPEN circuit breaker
    │   │   │   └── TemplateFanOutOrchestrator.java       # Core virtual-thread fan-out coordinator
    │   │   └── infrastructure/
    │   │       ├── FanOutSpringConfiguration.java        # Spring @Bean wiring driven by application.yml
    │   │       ├── InMemoryEngagementIndexAdapter.java   # In-memory index with cursor pagination & CAS
    │   │       ├── InMemoryIdempotencyAdapter.java       # In-memory lease & task ledger
    │   │       ├── LoggingDeadLetterQueueAdapter.java    # Structured SLF4J DLQ logger adapter
    │   │       ├── NoOpFanOutMetricsAdapter.java         # Default no-op metrics adapter
    │   │       └── SimulatedDownstreamEngagementAdapter.java # Simulates latency, pod capacity ceiling & 503 errors
    │   └── resources/
    │       └── application.yml                           # Virtual threads, regional & rate-limiter properties
    └── test/
        └── java/com/caseware/fanout/
            └── FanoutApplicationTests.java               # JUnit 5 suite (concurrency, residency, DAG, idempotency, DLQ)
```

## 4. Prerequisites
Java Development Kit (JDK) 21 or higher (tested on JDK 21 and JDK 24 with --release 21 / 24).

Apache Maven 3.9+

curl (optional, for triggering local simulation endpoints).

Verify your local toolchain:
```zsh
java -version
mvn -version
```
## 5. Step-by-Step: Running Automated Tests
Navigate to the project root directory:

```zsh
cd /path/to/fanout
Run the full JUnit 5 test suite:
```

```zsh
mvn clean test
```
(If your environment defaults to an older compiler release flag, run mvn -Dmaven.compiler.release=21 clean test.)

Verify the Surefire test report output:

Expected console summary: Tests run: 3, Failures: 0, Errors: 0, Skipped: 0

Validated scenarios in FanoutApplicationTests:

shouldEnforceBoundedConcurrencyAndDataResidencyAcrossLargeFanOut: Confirms strict EU_CENTRAL vs. CANADA_CENTRAL isolation and verifies in-flight downstream concurrency never exceeds the configured pod ceiling.

shouldHandleDeclinedAncestorVersionsAndWithdrawalCorrectly: Validates cumulative DAG resolution (v4 base with declined v5 receiving v7), duplicate event idempotency, and WITHDRAWN version rollback to v6.

shouldRouteToDeadLetterQueueAfterExhaustingRetries: Verifies exponential backoff retries, DLQ routing after max attempts, and uninterrupted fast metadata visibility.

## 6. Step-by-Step: Running the Project Locally
Start the Spring Boot application with the local profile active:

```zsh
mvn spring-boot:run -Dspring-boot.run.profiles=local
On startup, the application:
```
Enables Java 21 Virtual Threads (spring.threads.virtual.enabled=true).

Binds the worker to EU_CENTRAL (fanout.region=EU_CENTRAL).

Seeds 30 sample engagements for template IFRS-AUDIT-2026 at base version 2026.1.0 (with every 10th engagement having previously declined 2026.1.1).

Configures SimulatedDownstreamEngagementAdapter with a 5-pod concurrency ceiling and 150ms simulated processing latency.

Verify application health (in a second terminal):

```zsh
curl -s http://localhost:8080/actuator/health
```
Expected response:
```zsh
JSON
{"status":"UP"}
Trigger a PUBLISHED template fan-out event (2026.2.0, sequence 2):
```

```zsh
curl -X POST "http://localhost:8080/api/v1/local/simulate-publish?templateId=IFRS-AUDIT-2026&targetVersion=2026.2.0&eventType=PUBLISHED&sequenceNumber=2"
```

Expected JSON FanOutExecutionReport:

```zsh
JSON
{
  "eventId": "...",
  "templateId": "IFRS-AUDIT-2026",
  "region": "EU_CENTRAL",
  "totalEngagementsScanned": 30,
  "succeededCount": 30,
  "skippedIdempotentCount": 0,
  "deadLetteredCount": 0,
  "elapsed": "PT0.95S"
}
```

Trigger a WITHDRAWN template event (2026.2.0, sequence 3) to test rollback:

```zsh

curl -X POST "http://localhost:8080/api/v1/local/simulate-publish?templateId=IFRS-AUDIT-2026&targetVersion=2026.2.0&eventType=WITHDRAWN&sequenceNumber=3"
All 30 engagements revert cleanly to pending fallback version 2026.1.2.
```

Optional — Build and run as a standalone executable JAR:

```zsh
mvn clean package
java -jar target/template-publish-fanout-worker-1.0.0-SNAPSHOT.jar --spring.profiles.active=local
```