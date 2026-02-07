# CLAUDE.md - Project Guide for AI Assistants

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
- **Manual Kafka acknowledgment**: Messages are acknowledged in a `finally` block (always, even on failure). This prevents infinite retries but means failed partitions need manual restart via REST API.
- **Oracle LOG ERRORS**: The INSERT uses `LOG ERRORS INTO ERR$_TRANSACTION REJECT LIMIT UNLIMITED` so constraint violations go to an error table instead of failing the batch.
- **Job launch synchronization**: A `synchronized` block + `Thread.sleep(50)` in `BatchJobService` prevents ORA-08177 errors when multiple jobs start simultaneously. The `ISOLATION_READ_COMMITTED` setting in `BatchConfiguration` is the primary fix.
- **Chunk size**: 200 records per chunk (hardcoded in `BatchConfiguration`).
- **Retry/Skip**: 3 retries for transient DB errors, skip up to 100 records per job.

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
| `BatchJobService.java` | Launches Spring Batch jobs with synchronization |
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
- `csv.expected-field-count` - Expected fields per record (default: `8`)

## REST API

| Method | Endpoint | Purpose |
|--------|----------|---------|
| GET | `/api/health` | Health check (currently hardcoded "UP") |
| GET | `/api/info` | Application info |
| GET | `/api/stats` | All job statistics |
| GET | `/api/stats/{jobExecutionId}` | Stats for specific job |
| GET | `/api/stats/file/{fileName}` | Aggregated stats per file |
| GET | `/api/jobs/failed` | List failed jobs (currently broken - see known issues) |
| POST | `/api/jobs/restart/{jobExecutionId}` | Restart a failed job |

## Known Issues

See `docs/GITHUB_ISSUES.md` for the full code review with 28 identified issues across security, correctness, resilience, performance, and code quality. Key issues:

1. **Hardcoded credentials** in `application.yml` and `README.md`
2. **Sensitive data logged** by `TransactionSkipListener` and Hibernate TRACE logging
3. **Kafka always acknowledges** even on failure (`PartitionConsumerService:55`)
4. **Invalid amounts default to $0** instead of failing (`TransactionItemProcessor:62-64`)
5. **Oracle error count is global** not per-job (`BatchJobStatsListener:112`)
6. **`getFailedJobs()` always returns empty** (`BatchJobManagementService:76`)
7. **S3 stream resource leaks** on failure (`S3CsvItemReader`)
8. **All unit tests are broken** (NPE on null `csvProperties`)

## Code Conventions

- **Lombok**: All classes use `@Slf4j`, `@RequiredArgsConstructor`, `@Data`, `@Builder`
- **Spring Batch scope**: `@StepScope` for beans needing job parameters
- **Logging**: SLF4J via Lombok `@Slf4j`. Dedicated log files for skipped records, Kafka, and errors
- **Error handling**: Exceptions in batch steps are handled by Spring Batch retry/skip. Services catch and log.
- **No Spring Boot Actuator**: Custom health/info endpoints at `/api/health` and `/api/info`
- **Database**: Oracle-specific SQL (`LOG ERRORS`, `SELECT 1 FROM DUAL`)
- **Testing**: JUnit 5 + Spring Boot Test + Spring Batch Test + Spring Kafka Test
