# Transaction Batch Worker - API Documentation

## Core Components

### 1. PartitionConsumerService

**Purpose**: Kafka message consumer that receives partition metadata and triggers Spring Batch jobs.

**Location**: `com.transaction.batch.worker.service.PartitionConsumerService`

#### Main Listener

```java
@KafkaListener(
    topics = "${kafka.topic.partition}",
    groupId = "${kafka.consumer.group-id}"
)
public void consumePartition(
    @Payload PartitionData partitionData,
    @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
    @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
    @Header(KafkaHeaders.OFFSET) long offset,
    Acknowledgment acknowledgment)
```

**Functionality**:
- Listens to `amit-transaction-partitions` with 3 concurrent consumers (configured in `KafkaConsumerConfig`)
- Delegates processing to `BatchJobService`, which runs the batch job **synchronously** on the listener thread
- ACKs the Kafka offset **only after** the job exits with `ExitStatus.COMPLETED`
- On any exception, rethrows — `DefaultErrorHandler` in the container handles retries + DLT routing

**Acknowledgment Strategy**:
- The listener thread is held until the entire batch job completes (30-minute `MAX_POLL_INTERVAL_MS` accommodates this)
- Guarantees at-least-once delivery: no partition is silently lost even if the JVM crashes mid-job
- Kafka redelivery on failure is bounded by `retry-attempts` (default 3) before the message is routed to DLT

#### DLT Listener

```java
@KafkaListener(
    topics = "${kafka.topic.partition}.DLT",
    groupId = "${kafka.consumer.group-id}-dlt"
)
public void consumeDeadLetter(
    @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
    @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
    @Header(KafkaHeaders.OFFSET) long offset,
    @Payload(required = false) byte[] payload)
```

**Functionality**:
- Monitors `amit-transaction-partitions.DLT` using a separate consumer group (`transaction-workers-1-dlt`)
- Logs a `DEAD LETTER` error with topic, partition, offset, and payload size for every permanently failed message
- Payload is `byte[]` because `DeadLetterPublishingRecoverer` writes raw bytes to the DLT

---

### 2. BatchJobService

**Purpose**: Launches and monitors Spring Batch jobs for partition processing.

**Location**: `com.transaction.batch.worker.service.BatchJobService`

#### processPartitionWithBatch()

```java
public void processPartitionWithBatch(PartitionData partitionData)
```

**Functionality**:
- Converts `PartitionData` to JSON for Spring Batch job parameters
- Computes a deterministic **idempotency key** using SHA-256 of `bucketName|key|startByte|endByte`
- Runs the job synchronously via `syncJobLauncher` — blocks until the job reaches a terminal state
- After `run()` returns, checks `ExitStatus`: throws `RuntimeException` if status is not `COMPLETED`
- Catches `JobInstanceAlreadyCompleteException` and returns normally (enables safe Kafka redelivery ACK)

**Idempotency Key**:
```java
String raw = bucketName + "|" + key + "|" + startByte + "|" + endByte;
// SHA-256 hex digest used as uniqueJobId job parameter
```
Deterministic key ensures Spring Batch recognises a redelivered Kafka message as an already-completed job instance and skips reprocessing.

**Job Parameters**:
- `partitionData` — JSON-serialized partition metadata
- `uniqueJobId` — SHA-256 idempotency key
- `partitionNumber` — partition identifier for logging
- `bucketName` — S3 bucket name
- `key` — S3 object key
- `jobExecutionId` — job correlation ID from the master application

---

### 3. Spring Batch Components

#### S3CsvItemReader

**Purpose**: Spring Batch `ItemReader<String[]>` that streams CSV data from S3 using byte-range requests.

**Location**: `com.transaction.batch.worker.batch.S3CsvItemReader`

**Functionality**:
- Opens an S3 `GetObjectRequest` with `Range: bytes=startByte-endByte`
- Parses the response stream with OpenCSV using the configured delimiter
- Skips the first record if `csv.skip-header=true`
- Returns one `String[]` per `read()` call; returns `null` at end-of-stream (signals step completion)
- Closes the S3 stream in `close()` (called by Spring Batch after step completes or fails)

**Configuration**:
```yaml
csv:
  delimiter: "#"           # Change to "," for comma, "|" for pipe, etc.
  skip-header: true        # Set to false to process all rows
  expected-field-count: 8  # Validated in TransactionItemProcessor
```

#### TransactionItemProcessor

**Purpose**: Spring Batch `ItemProcessor<String[], Transaction>` that validates and transforms CSV records.

**Location**: `com.transaction.batch.worker.batch.TransactionItemProcessor`

**Functionality**:
- Validates field count matches `csv.expected-field-count` (throws `IllegalArgumentException` if not)
- Parses date with `yyyy-MM-dd` format (throws `IllegalArgumentException` on invalid date)
- Parses amounts with `BigDecimal` (throws `IllegalArgumentException` for non-empty invalid values)
- Returns a fully populated `Transaction` object on success
- Exceptions trigger Spring Batch's skip mechanism (up to `skipLimit` of 100 per job)

#### TransactionItemWriter

**Purpose**: Spring Batch `ItemWriter<Transaction>` that performs high-performance batch inserts.

**Location**: `com.transaction.batch.worker.batch.TransactionItemWriter`

**Functionality**:
- Uses `JdbcTemplate.batchUpdate()` with `BatchPreparedStatementSetter` for bulk inserts
- Oracle `INSERT ... LOG ERRORS INTO ERR$_TRANSACTION REJECT LIMIT UNLIMITED` prevents constraint violations from failing the entire chunk
- Commits chunks of 200 records (configured in `BatchConfiguration`)
- 2–3× faster than JPA/Hibernate for bulk inserts

**Implementation**:
```java
jdbcTemplate.batchUpdate(INSERT_SQL, new BatchPreparedStatementSetter() {
    @Override
    public void setValues(PreparedStatement ps, int i) throws SQLException {
        Transaction t = transactions.get(i);
        ps.setString(1, t.getTransactionId());
        ps.setString(2, t.getCustomerId());
        // ... remaining fields
    }
    @Override
    public int getBatchSize() { return transactions.size(); }
});
```

#### BatchJobStatsListener

**Purpose**: Captures and persists statistics for each Spring Batch job execution.

**Location**: `com.transaction.batch.worker.batch.BatchJobStatsListener`

**Functionality**:
- Implements `JobExecutionListener` — called before and after each job
- Records pre-job Oracle error count (from `ERR$_TRANSACTION`) as a baseline; computes per-job delta at completion
- Persists metrics to `BATCH_JOB_STATS` table using `REQUIRES_NEW` transaction (stats saved even if job fails)

**Statistics Tracked**:
- Job Execution ID, Job Instance ID, Job Name
- Status, Exit Code, Exit Message
- Start Time, End Time, Duration (seconds)
- Read Count, Write Count, Skip Count, Commit Count, Rollback Count
- Oracle error count (records routed to `ERR$_TRANSACTION` during this job)
- Partition metadata: bucket, S3 key, byte range, partition number

#### TransactionSkipListener

**Purpose**: Logs detailed information about records skipped during batch processing.

**Location**: `com.transaction.batch.worker.batch.TransactionSkipListener`

**Functionality**:
- Logs errors during READ, PROCESS, and WRITE phases at WARN level
- Provides record-level context for troubleshooting invalid data
- Skip limit is 100 per job (configured in `BatchConfiguration`)

---

### 4. KafkaConsumerConfig

**Purpose**: Configures the Kafka listener container factory with manual ACK, DLT error handling, and retry policy.

**Location**: `com.transaction.batch.worker.config.KafkaConsumerConfig`

**Key configuration**:
```java
// Consumer settings
configProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);            // one message at a time
configProps.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 1800000);  // 30 min for long jobs
configProps.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 300000);     // 5 min
configProps.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 60000);   // 1 min

// Error handler: retry up to retryAttempts times, then route to DLT
DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(dltKafkaTemplate());
DefaultErrorHandler errorHandler = new DefaultErrorHandler(
        recoverer, new FixedBackOff(retryBackoffMs, retryAttempts));
factory.setCommonErrorHandler(errorHandler);
```

**DLT producer** uses `ByteArraySerializer` to write the raw Kafka message bytes to `amit-transaction-partitions.DLT` without re-serialization.

---

### 5. BatchJobLauncherConfig

**Purpose**: Provides a synchronous `JobLauncher` bean.

**Location**: `com.transaction.batch.worker.config.BatchJobLauncherConfig`

```java
@Bean
public JobLauncher syncJobLauncher(JobRepository jobRepository) throws Exception {
    TaskExecutorJobLauncher launcher = new TaskExecutorJobLauncher();
    launcher.setJobRepository(jobRepository);
    launcher.setTaskExecutor(new SyncTaskExecutor());
    launcher.afterPropertiesSet();
    return launcher;
}
```

`SyncTaskExecutor` executes the batch job on the **calling thread** (the Kafka listener thread). `run()` returns only after the job reaches `COMPLETED` or `FAILED`. This ensures the Kafka ACK is tied to job completion rather than job launch.

---

### 6. Data Models

#### PartitionData
```java
public class PartitionData {
    private String bucketName;      // S3 bucket name
    private String key;             // S3 object key
    private long startByte;         // Start byte position
    private long endByte;           // End byte position
    private int partitionNumber;    // Logical partition identifier
    private String jobExecutionId;  // Job correlation ID from master app
}
```

#### Transaction
```java
public class Transaction {
    private String transactionId;        // Primary key
    private String customerId;           // Customer identifier
    private String transNum;             // Transaction number
    private LocalDate transactionDate;   // Parsed with yyyy-MM-dd
    private BigDecimal withdrawalAmount;
    private BigDecimal depositAmount;
    private String transactionType;      // e.g. CREDIT / DEBIT
    private BigDecimal balance;
}
```

---

## Message Flow

### 1. Kafka Message Reception
```json
{
  "bucketName": "transaction-data",
  "key": "transactions/large-file.csv",
  "startByte": 1000000,
  "endByte": 2000000,
  "partitionNumber": 5,
  "jobExecutionId": "job-123-456"
}
```

### 2. S3 Byte-Range Download
```http
GET /transaction-data/transactions/large-file.csv
Range: bytes=1000000-2000000
```

### 3. CSV Parsing (default `#` delimiter)
```csv
673440#245894#MGEIQ3RW9Q#2021-12-23#4459.12#3011.44#CREDIT#70945.54
```

### 4. Database Insert
```sql
INSERT INTO TRANSACTION
    (TRANSACTION_ID, CUSTOMER_ID, TRANS_NUM, TRANSACTION_DATE,
     WITHDRAWAL_AMOUNT, DEPOSIT_AMOUNT, TRANSACTION_TYPE, BALANCE)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)
LOG ERRORS INTO ERR$_TRANSACTION REJECT LIMIT UNLIMITED
```

---

## Error Handling Strategies

### Record-Level (Spring Batch skip)
- `IllegalArgumentException` (invalid field count, date, amount) and `ItemStreamException` are skippable
- Up to 100 skips per job; logged by `TransactionSkipListener`
- Constraint violations go to `ERR$_TRANSACTION` via `LOG ERRORS` — not counted as skips

### Job-Level (sync launcher + exit status check)
- If `JobExecution.getExitStatus()` is not `COMPLETED`, `BatchJobService` throws `RuntimeException`
- The exception propagates to `PartitionConsumerService`, which rethrows to the listener container

### Kafka-Level (DefaultErrorHandler + DLT)
- `DefaultErrorHandler` with `FixedBackOff(5000ms, 3 retries)` catches exceptions from the listener method
- After 1 original + 3 retries = **4 total attempts**, the message is published to `amit-transaction-partitions.DLT`
- The container seeks past the failed offset — no infinite redelivery loop

| Failure Scenario | Behavior |
|---|---|
| Invalid CSV record | Skipped (up to 100); rest of partition continues |
| Transient DB error | Spring Batch step retry (up to 3 within the step) |
| Constraint violation | `ERR$_TRANSACTION` table via `LOG ERRORS`; job continues |
| Job exits FAILED | Exception thrown → DLT retry cycle |
| Permanently failing | DLT after 4 total attempts; `consumeDeadLetter` logs DEAD LETTER |
| Kafka redelivery of completed partition | `JobInstanceAlreadyCompleteException` caught; ACKed silently |

---

## REST API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/api/health` | Health check — returns `{"status":"UP"}` |
| GET | `/api/info` | Application name and version |
| GET | `/api/stats` | All batch job statistics from `BATCH_JOB_STATS` |
| GET | `/api/stats/{jobExecutionId}` | Stats for a specific job execution |
| GET | `/api/stats/file/{fileName}` | Aggregated stats per S3 file (includes `runningPartitions` and `IN_PROGRESS` status) |
| GET | `/api/jobs/running` | Count and details of currently running job executions |
| GET | `/api/jobs/failed` | List failed jobs |
| POST | `/api/jobs/restart/{jobExecutionId}` | Restart a failed job |

Note: The application uses **custom REST endpoints** — Spring Boot Actuator is not included.

### `GET /api/jobs/running`

Returns all job executions currently in `STARTED` state, sourced from Spring Batch's
`BATCH_JOB_EXECUTION` table via `JobExplorer.findRunningJobExecutions()`.

**Sample response (jobs active)**:
```json
{
  "runningJobCount": 3,
  "runningJobs": [
    { "jobExecutionId": 101, "fileName": "transactions_2024.csv",
      "startTime": "2026-03-04T10:15:30", "elapsedSeconds": 45, "status": "STARTED" },
    { "jobExecutionId": 102, "fileName": "transactions_2024.csv",
      "startTime": "2026-03-04T10:15:31", "elapsedSeconds": 44, "status": "STARTED" }
  ]
}
```

**Sample response (batch complete)**:
```json
{ "runningJobCount": 0, "runningJobs": [] }
```

### `GET /api/stats/file/{fileName}` — `overallStatus` values

| `overallStatus` | Meaning |
|---|---|
| `IN_PROGRESS` | At least one partition is still actively running |
| `COMPLETED` | All terminal partitions succeeded; no partitions running |
| `PARTIAL_FAILURE` | Some partitions completed, some failed; none running |
| `FAILED` | No partitions completed; all terminal partitions failed |

The response also includes `runningPartitions` — the count of partitions currently in
`BATCH_JOB_EXECUTION` with `STATUS = 'STARTED'` matching this file name.

> **Note**: `partitionCount` reflects only terminal partitions (rows in `BATCH_JOB_STATS`).
> `partitionCount + runningPartitions` = total partitions seen so far.

---

## Performance Considerations

### Chunk Size
- 200 records per chunk (hardcoded in `BatchConfiguration`)
- Each chunk is committed as one database transaction
- Maximum ~200 records held in memory at any time

### Connection Pool
```yaml
spring:
  datasource:
    hikari:
      maximum-pool-size: 10
      minimum-idle: 2
      connection-timeout: 30000
      auto-commit: false
```

### Kafka Concurrency
- 3 concurrent listener threads (`factory.setConcurrency(3)`)
- Each listener thread blocks for its entire job duration (up to 30 min)
- `ISOLATION_READ_COMMITTED` on the `JobRepository` prevents ORA-08177 for concurrent Spring Batch metadata inserts

---

## Logging

### Key Log Messages

#### Successful Processing
```
INFO  - Received partition data: partition=5, bytes=1000000-2000000, file=s3://bucket/file.csv
INFO  - Starting batch job for partition 5
INFO  - Writing 200 transactions to database using JDBC batch
INFO  - Batch job completed successfully for partition 5 (executionId=45)
INFO  - Successfully processed partition 5 for file file.csv using Spring Batch
INFO  - Acknowledged Kafka message for partition 5
```

#### Skipped Record
```
WARN  - Skipped record during PROCESS phase. Record: [...] | Error: Invalid date format
```

#### DLT Routing
```
ERROR - Failed to process partition 5 for file s3://bucket/file.csv: ...
ERROR - DEAD LETTER: partition message permanently failed after max retries.
        topic=amit-transaction-partitions.DLT, partition=0, offset=12, payloadBytes=256
```

---

## Testing

### Unit Tests
- `TransactionItemProcessorTest` — 7 test cases; runs without Spring context or external dependencies
- Run with: `mvn test -Dtest=TransactionItemProcessorTest`

### Integration Tests
- `BatchConfigurationIntegrationTest`, `WorkerApplicationTests`, `CsvPropertiesTest` require live Oracle + Kafka
- Skip with: `mvn clean package -DskipTests`
