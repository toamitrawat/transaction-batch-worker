# Spring Batch Integration Guide

## Overview

The Transaction Batch Worker uses Spring Batch 5.2.4 to provide enterprise-grade batch processing with job management, fault tolerance, and execution history. Each Kafka message triggers one Spring Batch job that reads a byte-range of a CSV file from S3, validates and transforms each record, and batch-inserts into Oracle.

## Architecture

```
Kafka Message → PartitionConsumerService → BatchJobService → Spring Batch Job
                                                              ├── S3CsvItemReader
                                                              ├── TransactionItemProcessor
                                                              └── TransactionItemWriter (JdbcTemplate) → Oracle
```

The listener thread blocks inside `syncJobLauncher.run()` until the job completes, then ACKs the Kafka offset. This eliminates silent data loss: a failed job rethrows to the container's `DefaultErrorHandler`, which retries and eventually routes to DLT.

---

## Spring Batch Components

### 1. Job Configuration (`BatchConfiguration`)

**JobRepository** — uses `ISOLATION_READ_COMMITTED` instead of Spring Batch's default SERIALIZABLE. This prevents ORA-08177 errors when 3 concurrent listener threads insert Spring Batch metadata simultaneously.

```java
@Bean
@Primary
public JobRepository jobRepository() throws Exception {
    JobRepositoryFactoryBean factory = new JobRepositoryFactoryBean();
    factory.setDataSource(dataSource);
    factory.setTransactionManager(transactionManager);
    factory.setIsolationLevelForCreate("ISOLATION_READ_COMMITTED");
    factory.afterPropertiesSet();
    return factory.getObject();
}
```

**Job Definition**:
```java
@Bean
public Job transactionProcessingJob() throws Exception {
    return new JobBuilder("transactionProcessingJob", jobRepository())
            .incrementer(new RunIdIncrementer())
            .listener(batchJobStatsListener)
            .start(processPartitionStep())
            .build();
}
```

**Step Definition**:
```java
@Bean
public Step processPartitionStep() throws Exception {
    return new StepBuilder("processPartitionStep", jobRepository())
            .<String[], Transaction>chunk(200, transactionManager)
            .reader(s3CsvItemReader(null))
            .processor(transactionItemProcessor())
            .writer(transactionItemWriter())
            .faultTolerant()
            .retryLimit(3)
            .retry(TransientDataAccessException.class)
            .retry(DeadlockLoserDataAccessException.class)
            .retry(CannotAcquireLockException.class)
            .skipLimit(100)
            .skip(IllegalArgumentException.class)    // invalid CSV field, date, or amount
            .skip(ItemStreamException.class)         // S3 read errors
            .listener(transactionSkipListener)
            .build();
}
```

Note: Only `IllegalArgumentException` and `ItemStreamException` are skippable — `Exception.class` is intentionally excluded to ensure unexpected errors fail the job rather than being silently skipped.

### 2. ItemReader (`S3CsvItemReader`)

**Purpose**: Reads CSV records from a specific byte range of an S3 object.

- Uses `Range: bytes=startByte-endByte` S3 request header
- Streams through OpenCSV with the configured delimiter
- Skips the first record when `csv.skip-header=true` (unconditional — no content detection)
- Returns `null` at end of stream to signal step completion
- Closes the S3 stream in `close()`, called by Spring Batch after step ends

**Configuration**:
```yaml
csv:
  delimiter: "#"           # "#", ",", "|", "\t", etc.
  skip-header: true
  expected-field-count: 8
```

### 3. ItemProcessor (`TransactionItemProcessor`)

**Purpose**: Validates and transforms `String[]` CSV rows into `Transaction` objects.

- Validates field count against `csv.expected-field-count` — throws `IllegalArgumentException` on mismatch
- Parses `transactionDate` with strict `yyyy-MM-dd` format — throws `IllegalArgumentException` on failure
- Parses amounts with `BigDecimal` — throws `IllegalArgumentException` for non-empty invalid values
  (empty/null amounts default to `BigDecimal.ZERO`)
- All exceptions trigger Spring Batch's skip mechanism

### 4. ItemWriter (`TransactionItemWriter`)

**Purpose**: Batch-inserts `Transaction` objects into Oracle.

- `JdbcTemplate.batchUpdate()` with `BatchPreparedStatementSetter` — 2–3× faster than JPA
- INSERT uses `LOG ERRORS INTO ERR$_TRANSACTION REJECT LIMIT UNLIMITED` so constraint violations go to the error table without failing the chunk
- Each chunk of 200 records is committed in a single database transaction

### 5. BatchJobStatsListener

**Purpose**: Persists execution metrics for each job to `BATCH_JOB_STATS`.

- Captures Oracle error count from `ERR$_TRANSACTION` before the job starts as a baseline; computes per-job delta on completion
- Uses `REQUIRES_NEW` transaction so stats are always saved, even when the main job transaction rolls back

---

## Job Launcher Configuration (`BatchJobLauncherConfig`)

```java
@Bean
public JobLauncher syncJobLauncher(JobRepository jobRepository) throws Exception {
    TaskExecutorJobLauncher launcher = new TaskExecutorJobLauncher();
    launcher.setJobRepository(jobRepository);
    launcher.setTaskExecutor(new SyncTaskExecutor()); // runs on the calling thread
    launcher.afterPropertiesSet();
    return launcher;
}
```

`SyncTaskExecutor` executes the job on the **Kafka listener thread** synchronously. `run()` blocks until the job finishes. This design:

- Guarantees the Kafka ACK fires only after confirmed `COMPLETED` status
- Eliminates the risk of silently losing a partition when an async job fails after ACK
- Relies on `MAX_POLL_INTERVAL_MS = 1800000` (30 min) to prevent consumer group rebalance during long jobs
- `ISOLATION_READ_COMMITTED` handles concurrent metadata inserts from 3 listener threads

---

## Processing Flow

### 1. Message Reception

```java
@KafkaListener(topics = "${kafka.topic.partition}", groupId = "${kafka.consumer.group-id}")
public void consumePartition(@Payload PartitionData partitionData, Acknowledgment acknowledgment) {
    try {
        batchJobService.processPartitionWithBatch(partitionData);
        acknowledgment.acknowledge(); // ACKed only after COMPLETED
    } catch (Exception e) {
        log.error(...);
        throw e; // rethrow → DefaultErrorHandler → retries → DLT
    }
}
```

### 2. Job Execution

```java
public void processPartitionWithBatch(PartitionData partitionData) {
    String uniqueJobId = sha256(bucketName + "|" + key + "|" + startByte + "|" + endByte);

    JobParameters jobParameters = new JobParametersBuilder()
        .addString("partitionData", partitionDataJson)
        .addString("uniqueJobId", uniqueJobId)
        // ... additional params
        .toJobParameters();

    // Blocks until job reaches COMPLETED or FAILED
    JobExecution jobExecution = syncJobLauncher.run(transactionProcessingJob, jobParameters);

    if (!ExitStatus.COMPLETED.getExitCode().equals(jobExecution.getExitStatus().getExitCode())) {
        throw new RuntimeException("Batch job finished with: " + jobExecution.getExitStatus());
    }
}
```

### 3. Step Execution (per chunk of 200 records)

1. **Read**: `S3CsvItemReader.read()` returns one `String[]`
2. **Process**: `TransactionItemProcessor.process()` validates and transforms
3. **Write**: `TransactionItemWriter.write()` batch-inserts the chunk
4. Repeat until `read()` returns `null` (end of byte range)

---

## Kafka Error Handling (DefaultErrorHandler + DLT)

```java
// KafkaConsumerConfig
DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(dltKafkaTemplate());
DefaultErrorHandler errorHandler = new DefaultErrorHandler(
        recoverer, new FixedBackOff(retryBackoffMs, retryAttempts)); // default: 5000ms, 3 retries
factory.setCommonErrorHandler(errorHandler);
```

**Retry flow**:
1. Listener throws → `DefaultErrorHandler` catches
2. Waits `retry-backoff-ms` (5s), then redelivers the same message to the listener
3. After `retry-attempts` retries (default 3), total = 4 attempts
4. `DeadLetterPublishingRecoverer` publishes the raw message to `amit-transaction-partitions.DLT`
5. Container seeks past the failed offset — processing continues with the next message

**DLT monitoring**:
```java
@KafkaListener(topics = "${kafka.topic.partition}.DLT", groupId = "${kafka.consumer.group-id}-dlt")
public void consumeDeadLetter(..., byte[] payload) {
    log.error("DEAD LETTER: partition message permanently failed after max retries. " +
              "topic={}, partition={}, offset={}, payloadBytes={}", ...);
}
```

---

## Configuration Reference

```yaml
spring:
  batch:
    job:
      enabled: false              # Disable automatic startup execution
    jdbc:
      initialize-schema: never    # Batch tables created manually

  datasource:
    hikari:
      transaction-isolation: TRANSACTION_READ_COMMITTED
      maximum-pool-size: 10
      minimum-idle: 2
      auto-commit: false

  kafka:
    bootstrap-servers: localhost:29092
    consumer:
      enable-auto-commit: false
      properties:
        # 30 min — allows listener thread to hold the offset while running a long batch job
        max.poll.interval.ms: 1800000
        session.timeout.ms: 300000     # 5 min
        heartbeat.interval.ms: 60000   # 1 min

kafka:
  topic:
    partition: amit-transaction-partitions
  consumer:
    group-id: transaction-workers-1
    retry-attempts: 3        # Kafka-level retries before DLT (1 original + 3 = 4 total)
    retry-backoff-ms: 5000   # Wait between Kafka-level retries
```

---

## Spring Batch Metadata Tables

Spring Batch automatically manages these tables (create manually; `initialize-schema: never`):
- `BATCH_JOB_INSTANCE` — one row per unique job + parameters combination
- `BATCH_JOB_EXECUTION` — one row per job run
- `BATCH_JOB_EXECUTION_PARAMS` — job parameters
- `BATCH_STEP_EXECUTION` — per-step metrics
- `BATCH_JOB_EXECUTION_CONTEXT` — serialised job context
- `BATCH_STEP_EXECUTION_CONTEXT` — serialised step context

Custom statistics are also saved to `BATCH_JOB_STATS` by `BatchJobStatsListener`.

---

## Benefits of Spring Batch Integration

### 1. Reliable At-Least-Once Delivery
Synchronous job launcher + exit status check ensures every partition is confirmed before the Kafka offset advances.

### 2. Bounded Failure Handling
DLT prevents any single bad message from causing infinite Kafka redelivery. After 4 attempts the message is archived in DLT for inspection.

### 3. Idempotent Reprocessing
SHA-256 idempotency key lets workers safely handle Kafka redeliveries of already-completed partitions without duplicate inserts.

### 4. Fault Tolerance
- Record-level: skip up to 100 invalid records per job
- Chunk-level: retry transient DB errors up to 3 times
- Constraint violations: routed to `ERR$_TRANSACTION` via `LOG ERRORS`

### 5. Observability
- Spring Batch metadata tables track every job and step execution
- `BATCH_JOB_STATS` provides human-friendly per-job metrics including Oracle error delta
- `BatchJobStatsController` exposes stats via REST API
- `JobExplorer.findRunningJobExecutions()` powers `GET /api/jobs/running` and the
  `runningPartitions` field in `GET /api/stats/file/{fileName}`, giving support personnel
  live visibility into in-progress partitions without waiting for terminal state

---

## Testing

### Unit Test (no infrastructure required)
```bash
mvn test -Dtest=TransactionItemProcessorTest
```
7 test cases covering valid records, invalid date, invalid amount, wrong field count, etc.

### Integration Test (requires Oracle + Kafka)
```java
@SpringBootTest
@SpringBatchTest
public class BatchConfigurationIntegrationTest {
    @Autowired
    private JobLauncherTestUtils jobLauncherTestUtils;

    @Test
    public void testTransactionProcessingJob() throws Exception {
        JobExecution jobExecution = jobLauncherTestUtils.launchJob(jobParameters);
        assertEquals(BatchStatus.COMPLETED, jobExecution.getStatus());
    }
}
```

---

## Performance Tuning

### Chunk Size
200 records per chunk is the current default (hardcoded in `BatchConfiguration`). Adjust based on:
- Record size in bytes
- Available JVM heap
- Oracle redo log throughput

### Database Connection Pool
With 3 concurrent listener threads each running a synchronous batch job, `maximum-pool-size: 10` provides 3 active connections plus headroom for `BatchJobStatsListener` (`REQUIRES_NEW`) and metadata table writes.

### S3 Throughput
Each listener thread opens one S3 connection for streaming. No connection pool is needed — connections are short-lived per job.
