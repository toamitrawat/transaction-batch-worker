# Transaction Batch Worker - Architecture Guide

## System Architecture Overview

### Distributed Processing Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    DISTRIBUTED TRANSACTION PROCESSING SYSTEM                 │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  ┌─────────────────┐    ┌──────────────────────────┐    ┌─────────────────┐ │
│  │   Master App    │    │          Kafka           │    │  Worker Apps    │ │
│  │                 │    │  amit-transaction-       │    │ (This App)      │ │
│  │ • File Analysis │───▶│  partitions              │───▶│                 │ │
│  │ • Partitioning  │    │                          │    │ • Kafka listener│ │
│  │ • Job Control   │    │  amit-transaction-       │    │ • S3 Download   │ │
│  │                 │    │  partitions.DLT          │◀───│ • CSV Parsing   │ │
│  └─────────────────┘    └──────────────────────────┘    │ • DB Storage    │ │
│           │                                              └─────────────────┘ │
│           ▼                                                       │          │
│  ┌─────────────────┐                                    ┌─────────────────┐ │
│  │     AWS S3      │◄───────── byte-range download ─────│  Oracle Database│ │
│  │ • CSV Files     │                                    │ • TRANSACTION   │ │
│  │ • Large Datasets│                                    │ • ERR$_TRANSACTION│ │
│  └─────────────────┘                                    │ • BATCH_JOB_*   │ │
│                                                         │ • BATCH_JOB_STATS│ │
│                                                         └─────────────────┘ │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Component Interaction Flow

```
sequenceDiagram:
  Master App → S3: Upload CSV file
  Master App → Master App: Analyze file, create byte-range partitions
  Master App → Kafka: Publish PartitionData messages
  Kafka → Worker: Deliver message (offset not ACKed yet)
  Worker → Worker: Launch batch job synchronously (listener thread blocks)
  Worker → S3: GET byte range
  S3 → Worker: CSV data chunk
  Worker → Worker: Parse, validate, transform records
  Worker → Oracle: Batch INSERT (LOG ERRORS for constraint violations)
  Worker → Worker: Check ExitStatus == COMPLETED
  Worker → Kafka: ACK offset (only on COMPLETED)

  On failure:
  Worker → Kafka Container: Rethrow exception
  Kafka Container → Kafka Container: Retry up to retry-attempts times
  Kafka Container → amit-transaction-partitions.DLT: Publish failed message
  Worker DLT Listener: Log DEAD LETTER event
```

---

## Application Architecture

### Layered Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    PRESENTATION LAYER                        │
│  HealthController  BatchJobStatsController  GlobalException  │
│  /api/health       /api/stats               Handler          │
│  /api/info         /api/jobs/running                         │
│                    /api/jobs/restart                         │
├─────────────────────────────────────────────────────────────┤
│                     SERVICE LAYER                            │
│  ┌─────────────────────────┐  ┌──────────────────────────┐  │
│  │ PartitionConsumerService│  │ BatchJobService          │  │
│  │ • Kafka listener        │  │ • syncJobLauncher        │  │
│  │ • ACK after COMPLETED   │  │ • SHA-256 idempotency key│  │
│  │ • Rethrow on failure    │  │ • ExitStatus check       │  │
│  │ • DLT listener          │  │                          │  │
│  └─────────────────────────┘  └──────────────────────────┘  │
│  ┌─────────────────────────┐  ┌──────────────────────────┐  │
│  │BatchJobManagementService│  │ BatchJobStatsService     │  │
│  │ • getRunningJobs()      │  │ • getStatsByFileName()   │  │
│  │   JobExplorer.findRunning│  │ • runningPartitions count│  │
│  │ • restartJob()          │  │ • IN_PROGRESS status     │  │
│  │ • getFailedJobs()       │  │                          │  │
│  └─────────────────────────┘  └──────────────────────────┘  │
├─────────────────────────────────────────────────────────────┤
│                 BATCH PROCESSING LAYER                       │
│  S3CsvItemReader    TransactionItemProcessor  TransactionItem│
│  • byte-range S3    • field count validation  Writer         │
│  • OpenCSV stream   • date/amount parsing     • JdbcTemplate │
│  • header skip      • throws on invalid data  • LOG ERRORS   │
│                                               • 200 rec/chunk│
│  BatchJobStatsListener   TransactionSkipListener             │
│  • per-job Oracle delta  • skip event logging                │
├─────────────────────────────────────────────────────────────┤
│                  CONFIGURATION LAYER                         │
│  KafkaConsumerConfig     BatchConfiguration  BatchJobLauncher│
│  • DefaultErrorHandler   • JobRepository     Config          │
│  • DeadLetterPublishing  • READ_COMMITTED    • syncJobLauncher│
│    Recoverer             • Step definition   • SyncTaskExecutor│
│  • FixedBackOff(5s, 3)   • retry/skip policy                 │
│  • dltKafkaTemplate      AwsConfig  CsvProperties            │
└─────────────────────────────────────────────────────────────┘
```

### Message Processing Pipeline

```
Kafka Message → PartitionConsumerService → BatchJobService → Spring Batch Job
                       │                                            │
                 Error Handling                              Read (S3 byte range)
                 ACK on COMPLETED                           Process (validate/transform)
                 Rethrow on failure                         Write (JDBC batch INSERT)
                       │
                       ▼
              DefaultErrorHandler
              FixedBackOff(5s, 3 retries)
                       │
               after 4 attempts
                       ▼
          amit-transaction-partitions.DLT
          consumeDeadLetter() → ERROR log
```

---

## Design Patterns

### 1. Message-Driven Architecture with Bounded Retry

**Pattern**: Event-Driven Consumer with Dead Letter Topic
- Kafka listener triggers batch job; listener thread blocks until job completes
- Failed jobs rethrow to `DefaultErrorHandler` which retries with `FixedBackOff`
- After max retries, message published to DLT — no infinite loops

```java
@KafkaListener(topics = "${kafka.topic.partition}", groupId = "${kafka.consumer.group-id}")
public void consumePartition(@Payload PartitionData data, Acknowledgment ack) {
    try {
        batchJobService.processPartitionWithBatch(data); // blocks until COMPLETED
        ack.acknowledge();                               // ACK only on success
    } catch (Exception e) {
        log.error(...);
        throw e;  // → DefaultErrorHandler → retry → DLT
    }
}
```

### 2. Chunk-Oriented Processing Pattern (Spring Batch)

**Pattern**: Read-Process-Write with chunking
- Chunk size: 200 records per database transaction
- Memory efficient: at most 200 records held in memory at once

```java
.<String[], Transaction>chunk(200, transactionManager)
    .reader(s3CsvItemReader)
    .processor(transactionItemProcessor)
    .writer(transactionItemWriter)
    .faultTolerant()
    .retryLimit(3)
    .retry(TransientDataAccessException.class)
    .skipLimit(100)
    .skip(IllegalArgumentException.class)
    .skip(ItemStreamException.class)
```

### 3. Synchronous Job Launcher (ACK after completion)

**Pattern**: Blocking job execution tied to Kafka offset lifecycle
- `SyncTaskExecutor` runs the job on the Kafka listener thread
- Kafka offset is held un-ACKed for the entire job duration
- `MAX_POLL_INTERVAL_MS = 1800000` (30 min) prevents consumer group rebalance

### 4. Idempotent Job Execution

**Pattern**: Content-addressed job identity
- `uniqueJobId = SHA-256(bucketName|key|startByte|endByte)` is deterministic
- Spring Batch detects redelivered messages as `JobInstanceAlreadyCompleteException`
- `BatchJobService` catches it and returns normally — Kafka ACKs without reprocessing

---

## Scalability Architecture

### Horizontal Scaling

```
┌──────────────────────────── Kafka Topic ──────────────────────────────┐
│       amit-transaction-partitions (N partitions)                       │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐             │
│  │Partition │  │Partition │  │Partition │  │Partition │             │
│  │    0     │  │    1     │  │    2     │  │    3     │   ...       │
│  └──────────┘  └──────────┘  └──────────┘  └──────────┘             │
└───────┬──────────────┬──────────────┬──────────────┬─────────────────┘
        │              │              │              │
        ▼              ▼              ▼              ▼
┌─────────────┐ ┌─────────────┐ ┌─────────────┐ ┌─────────────┐
│  Worker     │ │  Worker     │ │  Worker     │ │  Worker     │
│ Instance 1  │ │ Instance 2  │ │ Instance 3  │ │ Instance 4  │
│ (port 8085) │ │ (port 8086) │ │ (port 8087) │ │ (port 8088) │
│ 3 listeners │ │ 3 listeners │ │ 3 listeners │ │ 3 listeners │
└──────┬──────┘ └──────┬──────┘ └──────┬──────┘ └──────┬──────┘
       └───────────────┴───────────────┴───────────────┘
                               │
                       ┌───────────────┐
                       │ Oracle Database│
                       │ (Shared)       │
                       └───────────────┘
```

**Scaling characteristics**:
- **Consumer group**: All workers join `transaction-workers-1`; Kafka distributes partitions automatically
- **Intra-worker parallelism**: Each worker runs 3 concurrent listener threads
- **No coordination needed**: Workers are stateless; each processes independently
- **Database**: `READ_COMMITTED` isolation + connection pool handles concurrent writers

---

## Fault Tolerance Design

### Error Handling Pyramid

```
┌─────────────────────────────────────────────────────────────┐
│              PERMANENTLY UNPROCESSABLE (DLT)                 │
│  After 4 attempts (1 original + 3 retries) → DLT            │
│  • Malformed Kafka payload                                   │
│  • DB permanently down                                       │
│  • Thread pool always saturated                              │
├─────────────────────────────────────────────────────────────┤
│              RECOVERABLE (Kafka Retry)                       │
│  DefaultErrorHandler retries up to retry-attempts times      │
│  • Transient S3 errors at job level                         │
│  • DB connection failures at job launch                      │
│  • Job exits FAILED/STOPPED/UNKNOWN                         │
├─────────────────────────────────────────────────────────────┤
│              CHUNK-LEVEL (Spring Batch Retry)                │
│  Retried up to 3 times within the step                       │
│  • TransientDataAccessException                             │
│  • DeadlockLoserDataAccessException                         │
│  • CannotAcquireLockException                               │
├─────────────────────────────────────────────────────────────┤
│              RECORD-LEVEL (Spring Batch Skip)                │
│  Logged and skipped (up to 100 per job)                     │
│  • InvalidArgumentException (bad date, amount, field count) │
│  • ItemStreamException (S3 read error for specific record)  │
├─────────────────────────────────────────────────────────────┤
│              CONSTRAINT VIOLATIONS (Oracle LOG ERRORS)       │
│  Routed to ERR$_TRANSACTION — job continues                  │
│  • Duplicate TRANSACTION_ID                                  │
│  • Other Oracle constraint violations                        │
└─────────────────────────────────────────────────────────────┘
```

---

## Data Flow Architecture

### Processing Data Flow

```
S3 byte range (raw bytes)
       │
       ▼ OpenCSV parse (delimiter: #)
String[] ["673440", "245894", "MGEIQ3RW9Q", "2021-12-23", "4459.12", "3011.44", "CREDIT", "70945.54"]
       │
       ▼ TransactionItemProcessor validates + transforms
Transaction(transactionId="MGEIQ3RW9Q", customerId="673440", transactionDate=2021-12-23, ...)
       │
       ▼ Chunk collection (200 records)
List<Transaction>
       │
       ▼ JdbcTemplate.batchUpdate() + LOG ERRORS
TRANSACTION table (success) / ERR$_TRANSACTION table (constraint violation)
```

### Byte Range Processing

```
┌──────────────────────── S3 OBJECT (e.g. 10GB CSV) ──────────────────────────┐
│                                                                               │
│  Bytes 0–2MB         │  Bytes 2–4MB       │  Bytes 4–6MB                    │
│  ┌───────────────┐   │  ┌─────────────┐   │  ┌─────────────┐                │
│  │ Partition 1   │   │  │ Partition 2 │   │  │ Partition 3 │                │
│  │ Worker A      │   │  │ Worker B    │   │  │ Worker C    │                │
│  └───────────────┘   │  └─────────────┘   │  └─────────────┘                │
│                                                                               │
│  Master sets boundaries at newline positions — no partial records             │
└───────────────────────────────────────────────────────────────────────────────┘
```

---

## Security Architecture

1. **AWS credentials**: Never hardcoded. Use IAM roles (EC2), environment variables, or AWS credentials file.
2. **Database credentials**: Use environment variables or a secrets manager in production.
3. **Data in transit**: HTTPS for S3, SSL for Kafka and Oracle.
4. **Logging**: Sensitive field values are not logged (only record index and error message on skip).

---

## Performance Architecture

### Database Optimization

```yaml
spring:
  datasource:
    hikari:
      maximum-pool-size: 10    # supports 3 concurrent batch jobs + stats + metadata writes
      minimum-idle: 2
      auto-commit: false
      connection-timeout: 30000
```

### Chunk Processing

- 200 records per chunk — balances throughput vs. rollback cost
- Oracle `LOG ERRORS` avoids chunk-level rollback for constraint violations
- Spring Batch step-level retry handles transient DB errors without rolling back the whole job

### Kafka Consumer Tuning

```yaml
kafka.consumer:
  max.poll.records: 1           # one message at a time — job runs synchronously
  max.poll.interval.ms: 1800000 # 30 min — listener thread holds offset during job
  session.timeout.ms: 300000    # 5 min broker-level heartbeat timeout
  heartbeat.interval.ms: 60000  # 1 min heartbeat interval
```
