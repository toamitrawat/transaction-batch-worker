# Changes Summary

This document tracks the significant changes made to the Transaction Batch Worker codebase across development sessions.

---

## Session 4 — 2026-03-04: In-Progress Batch Status Visibility

### Problem
Support personnel had no way to determine whether a batch was still running or had finished,
and no way to see how many partitions were actively processing for a given file.
`BATCH_JOB_STATS` is only written after a job reaches a terminal state, leaving in-flight
partitions invisible.

### Changes

#### `BatchJobManagementService.java` — `getRunningJobs()`
- Added `getRunningJobs()` method using the already-injected `JobExplorer`
- Calls `jobExplorer.findRunningJobExecutions("transactionProcessingJob")` — queries
  `BATCH_JOB_EXECUTION WHERE STATUS='STARTED'`
- Returns `runningJobCount` and a list of `{jobExecutionId, fileName, startTime, elapsedSeconds, status}`

#### `BatchJobManagementController.java` — `GET /api/jobs/running`
- Added `GET /api/jobs/running` endpoint delegating to `jobManagementService.getRunningJobs()`
- Returns `{runningJobCount: 0, runningJobs: []}` when the batch is fully done

#### `BatchJobStatsService.java` — `runningPartitions` + `IN_PROGRESS` status
- Injected `JobExplorer` via `@RequiredArgsConstructor`
- `getStatsByFileName()` now counts running executions filtered by `fileName` job parameter
- `overallStatus` updated: `IN_PROGRESS` is emitted when `runningPartitions > 0`, taking
  priority over terminal-only statuses
- `FileStatsResponse` inner class gains `runningPartitions` field

#### `BatchJobStatsController.java` — `runningPartitions` in response
- `GET /api/stats/file/{fileName}` response map includes `runningPartitions`

### Behaviour After Change

| Support question | Before | After |
|---|---|---|
| Is the batch still running? | No answer from this service | `GET /api/jobs/running` → `runningJobCount > 0` or `0` |
| How many partitions are active? | Invisible | `runningPartitions` in file stats response |
| What's the overall status mid-run? | Only terminal statuses | `overallStatus: IN_PROGRESS` while partitions are active |

### Known Limitations
- `partitionCount` in the file stats response reflects only terminal partitions (rows in
  `BATCH_JOB_STATS`). `partitionCount + runningPartitions` = total partitions seen so far.
- Partitions not yet delivered by Kafka will appear in neither count.

---

## Session 3 — 2026-03-04: Data Loss Fix + DLT

### Problem
Two data-loss scenarios were identified and fixed:

1. **Silent data loss on job failure**: `asyncJobLauncher` dispatched the batch job to a thread pool and returned immediately. `PartitionConsumerService` ACKed the Kafka message right after job launch — before the job finished. If the job then failed asynchronously, the message was already ACKed and lost.

2. **Infinite Kafka redelivery**: When the old non-ACK-on-failure behaviour was in place, a message that always threw the same exception (malformed payload, DB permanently down) would be redelivered indefinitely.

### Changes

#### `BatchJobLauncherConfig.java` — Sync launcher
- **Removed** `batchTaskExecutor` (`ThreadPoolTaskExecutor`) and `asyncJobLauncher`
- **Added** `syncJobLauncher` using `SyncTaskExecutor` — `run()` executes the job on the calling (Kafka listener) thread and blocks until the job reaches a terminal state

#### `BatchJobService.java` — Exit status check
- Renamed injected bean from `asyncJobLauncher` → `syncJobLauncher`
- Removed `synchronized (jobLaunchLock)` block — no longer needed since each listener thread runs its own job sequentially; `ISOLATION_READ_COMMITTED` handles concurrent metadata inserts
- After `syncJobLauncher.run()` returns, checks `ExitStatus`: throws `RuntimeException` if not `COMPLETED` (covers `FAILED`, `STOPPED`, `UNKNOWN`)
- Fixed import: `JobInstanceAlreadyCompleteException` moved from `org.springframework.batch.core.launch` to `org.springframework.batch.core.repository` in Spring Batch 5

#### `KafkaConsumerConfig.java` — DefaultErrorHandler + DLT
- Added `@Value` injection for `kafka.consumer.retry-attempts` and `kafka.consumer.retry-backoff-ms`
- Added `dltProducerFactory()` bean — `ByteArraySerializer` for both key and value
- Added `dltKafkaTemplate()` bean wrapping the DLT producer factory
- Replaced bare `new DefaultErrorHandler()` with `new DefaultErrorHandler(DeadLetterPublishingRecoverer, FixedBackOff(retryBackoffMs, retryAttempts))`

#### `PartitionConsumerService.java` — Rethrow + DLT listener
- Catch block now **rethrows** the exception so `DefaultErrorHandler` in the listener container manages retries and DLT routing
- Added `consumeDeadLetter()` `@KafkaListener` on `${kafka.topic.partition}.DLT`, consumer group `${kafka.consumer.group-id}-dlt`, payload `byte[]`

#### `application.yml` — DLT retry config
- Added `kafka.consumer.retry-attempts: 3`
- Added `kafka.consumer.retry-backoff-ms: 5000`

### Behaviour After Fix

| Scenario | Before | After |
|---|---|---|
| Job COMPLETED | ACK fired ~0ms after job launch | ACK fired after confirmed COMPLETED |
| Job FAILED (async) | ACK already sent — data lost | Exception thrown → DLT after retries |
| Permanently failing message | Infinite redelivery | 4 total attempts → DLT → logged |
| Transient failure (recovers on retry 2) | Would loop until manually fixed | Retried in-memory, succeeds, ACKed |
| Kafka redelivery of completed partition | `JobInstanceAlreadyCompleteException` caught; ACKed | Unchanged |

---

## Session 2 — 2026-03-04: Code Review Fixes (25 issues)

All 25 issues from the code review in `GITHUB_ISSUES.md` were implemented (except #5 hardcoded credentials, deferred to infrastructure).

### Key changes

#### `PartitionConsumerService.java`
- ACK moved to `try` block only — failures do NOT ACK; Kafka redelivers

#### `BatchJobService.java`
- `uniqueJobId` changed to SHA-256(`bucketName|key|startByte|endByte`) — deterministic, prevents duplicate processing on Kafka redelivery
- Catches `JobInstanceAlreadyCompleteException`, returns normally so Kafka ACKs

#### `TransactionItemProcessor.java`
- `parseBigDecimal()` now throws `IllegalArgumentException` for non-empty invalid values (previously silently defaulted to `BigDecimal.ZERO`)
- Uses constructor injection (`@RequiredArgsConstructor` + `final CsvProperties`)

#### `BatchConfiguration.java`
- Skip narrowed from `Exception.class` to `IllegalArgumentException` and `ItemStreamException` only

#### `BatchJobStatsListener.java`
- Uses `ConcurrentHashMap<Long, Long> preJobErrorCounts` for per-job Oracle error delta (was global count)

#### `S3CsvItemReader.java`
- Removed `isHeaderRow()` content-detection logic; uses `csvProperties.isSkipHeader()` unconditionally

#### `GlobalExceptionHandler.java` (new)
- `@RestControllerAdvice` at `controller/GlobalExceptionHandler.java`

---

## Session 1 — Initial Implementation

### Architecture (new, replacing direct processing)

**Old**:
```
Kafka → PartitionConsumerService → TransactionProcessingService → JPA Repository → Oracle
```

**New**:
```
Kafka → PartitionConsumerService → BatchJobService → Spring Batch Job
                                                      ├── S3CsvItemReader
                                                      ├── TransactionItemProcessor
                                                      └── TransactionItemWriter (JdbcTemplate) → Oracle
```

### Removed Components
- `TransactionProcessingService.java` — replaced by Spring Batch
- `TransactionRepository.java` — replaced by `JdbcTemplate`
- `PartitionDataTasklet.java` — dead code removed
- JPA/Hibernate — all `@Entity` annotations and Hibernate config removed

### New Components
- `BatchConfiguration.java` — job, step, chunk size (200), retry/skip policy
- `S3CsvItemReader.java` — byte-range S3 streaming with OpenCSV
- `TransactionItemProcessor.java` — CSV row → `Transaction` validation + transformation
- `TransactionItemWriter.java` — `JdbcTemplate.batchUpdate()` with Oracle `LOG ERRORS`
- `BatchJobStatsListener.java` — job execution metrics persisted to `BATCH_JOB_STATS`
- `TransactionSkipListener.java` — logs skipped record details
- `BatchJobLauncherConfig.java` — job launcher configuration
- `GlobalExceptionHandler.java` — `@RestControllerAdvice` for REST controllers

### Technology Changes

| Component | Before | After |
|---|---|---|
| Data access | JPA/Hibernate | JdbcTemplate |
| Processing | Manual loops | Spring Batch chunks (200 records) |
| Error handling | try-catch with nulls | Skip mechanism with listener |
| Transaction entity | `@Entity` | Plain POJO |
| Commit strategy | `saveAll()` | Batch `PreparedStatement` |
| Insert error handling | Chunk rollback | Oracle `LOG ERRORS` to `ERR$_TRANSACTION` |
