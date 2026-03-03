# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Transaction Batch Worker is a Spring Boot 3.4.11 / Spring Batch application (Java 21) that processes large CSV transaction files in a distributed manner. It consumes Kafka messages containing S3 byte-range partition metadata, reads CSV chunks from AWS S3, parses records into `Transaction` objects, and batch-inserts them into an Oracle database.

## Build & Run

```bash
# Build
mvn clean package

# Run (requires Oracle DB, Kafka, and AWS S3 access)
mvn spring-boot:run

# Run tests
mvn test

# Run a single test class
mvn test -Dtest=TransactionItemProcessorTest

# Package without tests
mvn clean package -DskipTests
```

## Architecture

```
Kafka Message (PartitionData)
  -> PartitionConsumerService (Kafka listener)
    -> BatchJobService (launches Spring Batch job)
      -> S3CsvItemReader (reads CSV byte-range from S3)
      -> TransactionItemProcessor (parses String[] -> Transaction)
      -> TransactionItemWriter (batch INSERT into Oracle with LOG ERRORS)
      -> BatchJobStatsListener (saves job metrics)
```

### Key Design Decisions

- **Byte-range partitioning**: The master app splits CSV files into byte ranges. Each worker processes one partition. The master must set byte boundaries at newline positions.
- **Synchronous job launcher**: `BatchJobLauncherConfig` provides a `syncJobLauncher` bean using `SyncTaskExecutor`. `run()` blocks the Kafka listener thread until the job reaches a terminal state. Kafka ACK fires only after confirmed `ExitStatus.COMPLETED` — no silent data loss.
- **Dead Letter Topic (DLT)**: `KafkaConsumerConfig` wires `DefaultErrorHandler` with `DeadLetterPublishingRecoverer` and `FixedBackOff(5000ms, 3 retries)`. After 4 total attempts, the failing message is published to `amit-transaction-partitions.DLT` and the offset is seeked past. `PartitionConsumerService.consumeDeadLetter()` logs every DLT event.
- **Oracle LOG ERRORS**: The INSERT uses `LOG ERRORS INTO ERR$_TRANSACTION REJECT LIMIT UNLIMITED` so constraint violations go to an error table instead of failing the batch.
- **ORA-08177 prevention**: `ISOLATION_READ_COMMITTED` on the custom `JobRepository` in `BatchConfiguration` is the primary fix for concurrent Spring Batch metadata inserts from 3 listener threads. No `synchronized` block or sleep needed.
- **Idempotency key**: `BatchJobService` computes `uniqueJobId = SHA-256(bucketName|key|startByte|endByte)`. Spring Batch detects redelivered Kafka messages as `JobInstanceAlreadyCompleteException` — caught and ACKed silently.
- **Chunk size**: 200 records per chunk (hardcoded in `BatchConfiguration`).
- **Retry/Skip**: 3 retries for transient DB errors; skip up to 100 records per job (`IllegalArgumentException` and `ItemStreamException` only — `Exception.class` excluded).

## Project Structure

```
src/main/java/com/transaction/batch/worker/
  config/         - Spring configuration (Batch, Kafka, AWS, CSV properties)
  batch/          - Spring Batch components (Reader, Processor, Writer, Listeners)
  service/        - Business logic (Kafka consumer, job launching, management)
  controller/     - REST endpoints (health, stats, job management)
  repository/     - Data access (BatchJobStatsRepository)
  model/          - Data models (Transaction, PartitionData, BatchJobStats)
```

## Key Files

| File | Purpose |
|------|---------|
| `BatchConfiguration.java` | Defines Spring Batch job, step, chunk size, retry/skip policy |
| `S3CsvItemReader.java` | Streams CSV from S3 byte range using OpenCSV |
| `TransactionItemProcessor.java` | Validates and transforms CSV rows to Transaction objects |
| `TransactionItemWriter.java` | Batch INSERT with Oracle DML error logging |
| `PartitionConsumerService.java` | Kafka listener that triggers batch jobs |
| `BatchJobService.java` | Launches Spring Batch jobs synchronously; checks ExitStatus |
| `BatchJobLauncherConfig.java` | Provides `syncJobLauncher` with `SyncTaskExecutor` |
| `BatchJobStatsListener.java` | Collects and persists job execution metrics |
| `application.yml` | All configuration (DB, Kafka, AWS, CSV, logging) |

## Configuration

All config is in `src/main/resources/application.yml`. Key properties:

- `spring.datasource.*` - Oracle DB connection (currently hardcoded credentials)
- `spring.kafka.bootstrap-servers` - Kafka broker address
- `kafka.topic.partition` - Kafka topic name (`amit-transaction-partitions`)
- `kafka.consumer.group-id` - Consumer group (`transaction-workers-1`)
- `aws.region` - AWS region for S3
- `csv.delimiter` - CSV field separator (default: `#`)
- `csv.skip-header` - Whether to skip header row (default: `true`)
- `csv.expected-field-count` - Expected fields per record (default: `8`, set as Java default in `CsvProperties`, not in `application.yml`)
- `kafka.consumer.retry-attempts` - Kafka-level retries before DLT routing (default: `3`; total = 1 + 3 = 4)
- `kafka.consumer.retry-backoff-ms` - Wait between Kafka-level retries (default: `5000`)
- `server.port` - HTTP server port (`8085`)

## REST API

| Method | Endpoint | Purpose |
|--------|----------|---------|
| GET | `/api/health` | Health check (currently hardcoded "UP") |
| GET | `/api/info` | Application info |
| GET | `/api/stats` | All job statistics |
| GET | `/api/stats/{jobExecutionId}` | Stats for specific job |
| GET | `/api/stats/file/{fileName}` | Aggregated stats per file (includes `runningPartitions` + `IN_PROGRESS` overallStatus) |
| GET | `/api/jobs/running` | Count + details of currently running jobs (queries `BATCH_JOB_EXECUTION STATUS=STARTED`) |
| GET | `/api/jobs/failed` | List failed jobs (currently broken - see known issues) |
| POST | `/api/jobs/restart/{jobExecutionId}` | Restart a failed job |

## Known Issues

See `docs/GITHUB_ISSUES.md` for the full code review. Most issues resolved. Remaining:

1. **Hardcoded credentials** in `application.yml` — deferred to infrastructure (use env vars or secrets manager)
2. **`getFailedJobs()` always returns empty** (`BatchJobManagementService`) — not yet fixed
3. **`@SpringBootTest` tests fail** — `CsvPropertiesTest`, `BatchConfigurationIntegrationTest`, and `WorkerApplicationTests` require a live Oracle DB and Kafka. `TransactionItemProcessorTest` works without Spring context and passes (7/7).

## Code Conventions

- **Lombok**: All classes use `@Slf4j`, `@RequiredArgsConstructor`, `@Data`, `@Builder`
- **Spring Batch scope**: `@StepScope` for beans needing job parameters
- **Logging**: SLF4J via Lombok `@Slf4j`. Dedicated log files for skipped records, Kafka, and errors
- **Error handling**: Exceptions in batch steps are handled by Spring Batch retry/skip. Services catch and log.
- **No Spring Boot Actuator**: Custom health/info endpoints at `/api/health` and `/api/info`
- **Database**: Oracle-specific SQL (`LOG ERRORS`, `SELECT 1 FROM DUAL`)
- **Testing**: JUnit 5 + Spring Boot Test + Spring Batch Test + Spring Kafka Test
