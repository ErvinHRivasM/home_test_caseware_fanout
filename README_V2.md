# Template Publish Fan-Out Worker (Java 21, Spring Boot 3.3 & AWS Terraform)

A resilient, region-isolated fan-out worker built with **Java 21 (Virtual Threads)**, **Spring Boot 3.3**, and **Terraform (AWS)**. It propagates `Product Template` publish and withdrawal events across active customer `Engagement Files` (~800,000 engagements across ~4,000 firms, skewed up to ~40,000 engagements per firm) while protecting a capacity-constrained legacy downstream service (~1 minute per engagement rehydration) and enforcing strict data residency (`US_EAST`, `EU_CENTRAL`, `CANADA_CENTRAL`).

---

## 1. Final Production Architecture & Key Hardening Details

* **Global Control Plane (`us-east-1`):**
    * Stores product templates, non-linear version DAGs, deterministic JSON diffs (`jsonPointerPath` verification), and immutable human-readable summaries (`summarySha256`) cached per `(templateId, vFrom, vTo)` in an **S3 Object Lock (WORM)** bucket with a `DenyPermanentDeleteAndLockBypass` bucket policy (7-year retention for March-to-November regulatory audit proof).
    * Routes `TemplatePublished` and `TemplateWithdrawn` events via **AWS EventBridge** to regional **SQS FIFO** queues grouped by `templateId`.
* **Regional Data Planes (`us-east-1`, `eu-central-1`, `ca-central-1`):**
    * **Strict Isolation & Private Connectivity:** Dedicated **AWS KMS** key per region, private subnets with zero public IP (`assign_public_ip = false`), **Gateway & Interface VPC Endpoints** (DynamoDB, SQS, KMS, ECR, CloudWatch Logs), least-privilege IAM roles, and **ECS Fargate Application Auto Scaling** driven by SQS queue depth (`1` to `4` tasks).
    * **Phase 1 — Fast Metadata Index & Decision Reconciliation (`<10s` UI Visibility):** Evaluates DAG transitions (`VersionDagResolver`), executes optimistic conditional writes (`compareAndSwapMetadata` by `lastAppliedSequence`), and reconciles `EngagementDecisionRecorded` (`ACCEPTED` / `DECLINED`) events atomically (`applyDecision`) with `summarySha256` audit traceability.
    * **Phase 2 — Capacity-Protected Downstream Sync:** `TemplateFanOutOrchestrator` runs over **Java 21 Virtual Threads** via HTTP/2 (`HttpDownstreamEngagementAdapter`), classifying transient errors (`429`, `408`, `5xx`, timeouts) for AIMD throttling (`AdaptiveTokenBucketLimiter`), circuit breaking (`SimpleCircuitBreaker`), and jittered retries (`RetryBackoffPolicy`), while routing permanent `4xx` errors (`DownstreamNonRetryableException`) or exhausted retries directly to the regional **SQS FIFO DLQ** (`SqsDeadLetterQueueAdapter`) with `releaseLease(...)` support for controlled redrive.

---

## 2. Project Structure

```text
fanout/
├── pom.xml
├── Dockerfile
├── README.md
├── infra/
│   └── terraform/
│       ├── versions.tf
│       ├── main.tf
│       ├── variables.tf
│       └── modules/
│           ├── global_control_plane/
│           │   └── main.tf
│           └── regional_data_plane/
│               └── main.tf
└── src/
    ├── main/
    │   ├── java/com/caseware/fanout/
    │   │   ├── FanOutWorkerApplication.java
    │   │   ├── domain/
    │   │   │   ├── DataRegion.java
    │   │   │   ├── EngagementDecisionRecorded.java
    │   │   │   ├── EngagementMetadata.java
    │   │   │   ├── EngagementUpdateTask.java
    │   │   │   ├── FanOutExecutionReport.java
    │   │   │   ├── PublishEventType.java
    │   │   │   ├── TaskStatus.java
    │   │   │   ├── TemplatePublishEvent.java
    │   │   │   └── VersionDagResolver.java
    │   │   ├── ports/
    │   │   │   ├── DeadLetterQueuePort.java
    │   │   │   ├── DownstreamEngagementPort.java
    │   │   │   ├── EngagementIndexPort.java
    │   │   │   ├── FanOutMetricsPort.java
    │   │   │   └── IdempotencyStorePort.java
    │   │   ├── application/
    │   │   │   ├── AdaptiveTokenBucketLimiter.java
    │   │   │   ├── RetryBackoffPolicy.java
    │   │   │   ├── SimpleCircuitBreaker.java
    │   │   │   └── TemplateFanOutOrchestrator.java
    │   │   └── infrastructure/
    │   │       ├── FanOutSpringConfiguration.java
    │   │       ├── InMemoryEngagementIndexAdapter.java
    │   │       ├── InMemoryIdempotencyAdapter.java
    │   │       ├── LoggingDeadLetterQueueAdapter.java
    │   │       ├── NoOpFanOutMetricsAdapter.java
    │   │       ├── SimulatedDownstreamEngagementAdapter.java
    │   │       └── aws/
    │   │           ├── AwsProductionSpringConfiguration.java
    │   │           ├── DownstreamNonRetryableException.java
    │   │           ├── DynamoDbEngagementIndexAdapter.java
    │   │           ├── DynamoDbIdempotencyAdapter.java
    │   │           ├── HttpDownstreamEngagementAdapter.java
    │   │           ├── MicrometerFanOutMetricsAdapter.java
    │   │           ├── SqsDeadLetterQueueAdapter.java
    │   │           └── SqsTemplateEventConsumer.java
    │   └── resources/
    │       ├── application.yml
    │       └── application-prod.yml
    └── test/
        └── java/com/caseware/fanout/
            └── FanoutApplicationTests.java
```

## 3. Prerequisites
   JDK 21+ and Apache Maven 3.9+

Docker (for building the container image)

Terraform >= 1.7.0 and AWS CLI v2 (for multi-region AWS deployment)

## 4. Step-by-Step: Running Automated Tests
   Navigate to the project root and run the JUnit 5 test suite:
```zsh
mvn clean test
```
(If your environment defaults to an older compiler release flag, run mvn -Dmaven.compiler.release=21 clean test.)

Confirm the output reports zero failures (Tests run: 3, Failures: 0, Errors: 0, Skipped: 0), verifying regional isolation, bounded concurrency, cumulative DAG declines/withdrawals, idempotency, and DLQ routing.

## 5. Step-by-Step: Running Locally (local Profile)
   Start the Spring Boot worker with the local profile active (uses in-memory DynamoDB/SQS equivalents and seeds 30 sample engagements in EU_CENTRAL):

```zsh
mvn spring-boot:run -Dspring-boot.run.profiles=local
```
Verify health status:

```zsh
curl -s http://localhost:8080/actuator/health

```
Simulate publishing template version 2026.2.0 (PUBLISHED):

```zsh
curl -X POST "http://localhost:8080/api/v1/local/simulate-publish?templateId=IFRS-AUDIT-2026&targetVersion=2026.2.0&eventType=PUBLISHED&sequenceNumber=2"
```
Simulate withdrawing version 2026.2.0 (WITHDRAWN) to verify fallback rollback:

```zsh
curl -X POST "http://localhost:8080/api/v1/local/simulate-publish?templateId=IFRS-AUDIT-2026&targetVersion=2026.2.0&eventType=WITHDRAWN&sequenceNumber=3"
```
## 6. Step-by-Step: Production Deployment on AWS (prod Profile + Terraform)
   Build and push the Java 21 container image to Amazon ECR:

```zsh
docker build -t template-publish-fanout-worker:1.0.0 .
docker tag template-publish-fanout-worker:1.0.0 <ACCOUNT_ID>[.dkr.ecr.us-east-1.amazonaws.com/template-publish-fanout-worker:1.0.0](https://.dkr.ecr.us-east-1.amazonaws.com/template-publish-fanout-worker:1.0.0)
docker push <ACCOUNT_ID>[.dkr.ecr.us-east-1.amazonaws.com/template-publish-fanout-worker:1.0.0](https://.dkr.ecr.us-east-1.amazonaws.com/template-publish-fanout-worker:1.0.0)
```
(Replicate or push the image to regional ECR registries in eu-central-1 and ca-central-1.)

Initialize and validate Terraform multi-region infrastructure:

```zsh
cd infra/terraform
terraform init
terraform validate
```

Review and apply the infrastructure plan:

```zsh
terraform plan \
-var="environment=prod" \
-var="worker_image_uri=<ACCOUNT_ID>[.dkr.ecr.us-east-1.amazonaws.com/template-publish-fanout-worker:1.0.0](https://.dkr.ecr.us-east-1.amazonaws.com/template-publish-fanout-worker:1.0.0)" \
-var='legacy_service_urls={"US_EAST":"[https://engagement-internal.us.caseware.local](https://engagement-internal.us.caseware.local)","EU_CENTRAL":"[https://engagement-internal.eu.caseware.local](https://engagement-internal.eu.caseware.local)","CANADA_CENTRAL":"[https://engagement-internal.ca.caseware.local](https://engagement-internal.ca.caseware.local)"}'

terraform apply -auto-approve \
-var="environment=prod" \
-var="worker_image_uri=<ACCOUNT_ID>[.dkr.ecr.us-east-1.amazonaws.com/template-publish-fanout-worker:1.0.0](https://.dkr.ecr.us-east-1.amazonaws.com/template-publish-fanout-worker:1.0.0)" \
-var='legacy_service_urls={"US_EAST":"[https://engagement-internal.us.caseware.local](https://engagement-internal.us.caseware.local)","EU_CENTRAL":"[https://engagement-internal.eu.caseware.local](https://engagement-internal.eu.caseware.local)","CANADA_CENTRAL":"[https://engagement-internal.ca.caseware.local](https://engagement-internal.ca.caseware.local)"}'
```

Verify Regional ECS Fargate Services & CloudWatch Alarms:

Confirm the ECS tasks in us-east-1, eu-central-1, and ca-central-1 pass /actuator/health/readiness and start polling their regional SQS FIFO queues (Started SQS FIFO consumer for queueUrl=...).

Confirm the CloudWatch alarm fanout-dlq-messages-<REGION>-prod is in OK state.


### Step-by-Step: Tests, Local Execution & AWS Deployment
Run Automated Tests
```zsh
mvn clean test
```
Run Locally (local Profile)
```zsh
mvn spring-boot:run -Dspring-boot.run.profiles=local
curl -s http://localhost:8080/actuator/health
curl -X POST "http://localhost:8080/api/v1/local/simulate-publish?templateId=IFRS-AUDIT-2026&targetVersion=2026.2.0&eventType=PUBLISHED&sequenceNumber=2"
curl -X POST "http://localhost:8080/api/v1/local/simulate-publish?templateId=IFRS-AUDIT-2026&targetVersion=2026.2.0&eventType=WITHDRAWN&sequenceNumber=3"
```
Build Container & Deploy with Terraform (prod Profile)
```zsh
docker build -t template-publish-fanout-worker:1.0.0 .
docker tag template-publish-fanout-worker:1.0.0 <ACCOUNT_ID>[.dkr.ecr.us-east-1.amazonaws.com/template-publish-fanout-worker:1.0.0](https://.dkr.ecr.us-east-1.amazonaws.com/template-publish-fanout-worker:1.0.0)
docker push <ACCOUNT_ID>[.dkr.ecr.us-east-1.amazonaws.com/template-publish-fanout-worker:1.0.0](https://.dkr.ecr.us-east-1.amazonaws.com/template-publish-fanout-worker:1.0.0)

cd infra/terraform
terraform init
terraform validate
terraform apply -auto-approve \
-var="environment=prod" \
-var="worker_image_uri=<ACCOUNT_ID>[.dkr.ecr.us-east-1.amazonaws.com/template-publish-fanout-worker:1.0.0](https://.dkr.ecr.us-east-1.amazonaws.com/template-publish-fanout-worker:1.0.0)" \
-var='legacy_service_urls={"US_EAST":"[https://engagement-internal.us.caseware.local](https://engagement-internal.us.caseware.local)","EU_CENTRAL":"[https://engagement-internal.eu.caseware.local](https://engagement-internal.eu.caseware.local)","CANADA_CENTRAL":"[https://engagement-internal.ca.caseware.local](https://engagement-internal.ca.caseware.local)"}'
```