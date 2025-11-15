# Transaction Batch Worker - API Documentation

## Core Components

### 1. PartitionConsumerService

**Purpose**: Kafka message consumer that receives partition metadata and triggers Spring Batch jobs.

**Location**: `com.transaction.batch.worker.service.PartitionConsumerService`

#### Key Methods

```java
@KafkaListener(
    topics = "${kafka.topic.partition}",
    groupId = "${kafka.consumer.group-id}",
    concurrency = "3"  // Process up to 3 partitions in parallel
)
public void consumePartition(
    @Payload PartitionData partitionData,
    @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
    @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
    @Header(KafkaHeaders.OFFSET) long offset,
    Acknowledgment acknowledgment)
```

**Functionality**:
- Listens to Kafka topic with 3 concurrent consumers for parallel processing
- Extracts partition metadata from Kafka message
- Delegates processing to `BatchJobService` to launch Spring Batch job
- Acknowledges message immediately after job launch (Option A strategy)
- Enables parallel processing of multiple partitions simultaneously
- Handles errors with comprehensive logging

**Acknowledgment Strategy (Option A)**:
- Messages acknowledged immediately after Spring Batch job is launched
- Jobs run asynchronously after acknowledgment
- Risk: If job fails later, message won't be automatically retried
- Benefit: Maximum parallelism - Kafka doesn't wait for job completion
- Monitor job status via Spring Batch metadata tables or logs

### 2. BatchJobService

**Purpose**: Service layer that launches and manages Spring Batch jobs for partition processing.

**Location**: `com.transaction.batch.worker.service.BatchJobService`

#### Key Methods

##### processPartitionWithBatch()
```java
public void processPartitionWithBatch(PartitionData partitionData)
```

**Functionality**:
- Converts PartitionData to JSON for job parameters
- Creates unique job identifier: `jobExecutionId + "-partition-" + partitionNumber`
- Builds job parameters with uniqueness guaranteed
- Uses synchronized block to prevent ORA-08177 errors
- Launches Spring Batch job asynchronously with 50ms delay between launches
- Returns immediately after launch (non-blocking)
- Throws exception if job launch fails

**Concurrency Control**:
```java
synchronized (jobLaunchLock) {
    jobExecution = asyncJobLauncher.run(transactionProcessingJob, jobParameters);
    Thread.sleep(50); // Ensure DB transaction completes
}
```
- Prevents simultaneous INSERT operations on Spring Batch metadata tables
- Allows jobs to run in parallel after successful launch
- Minimal performance impact (50ms × 3 partitions = 150ms total delay)

**Job Parameters**:
- `partitionData`: JSON serialized partition metadata
- `uniqueJobId`: Unique identifier (jobExecutionId + partition number)
- `partitionNumber`: Partition identifier for logging
- `bucketName`: S3 bucket name
- `key`: S3 object key
- `jobExecutionId`: Job correlation ID from master app
- `timestamp`: Additional uniqueness factor

### 3. Spring Batch Components

#### S3CsvItemReader

**Purpose**: Spring Batch ItemReader that streams CSV data from S3 using byte-range requests.

**Location**: `com.transaction.batch.worker.batch.S3CsvItemReader`

**Functionality**:
- Downloads specific byte range from S3
- Streams CSV parsing (memory efficient)
- Skips header row if configured
- Returns one CSV record (String[]) per read

#### TransactionItemProcessor

**Purpose**: Spring Batch ItemProcessor that validates and transforms CSV records to Transaction objects.

**Location**: `com.transaction.batch.worker.batch.TransactionItemProcessor`

**Functionality**:
- Validates field count
- Parses and validates date format (yyyy-MM-dd)
- Converts amounts to BigDecimal
- Throws exceptions for invalid records (triggers skip mechanism)

**Data Validation**:
- Date format: `yyyy-MM-dd`
- Numeric fields: BigDecimal
- Required fields: All 8 fields must be present
- Field separator: Configurable via `csv.delimiter` (default: `#`)
- Invalid records are skipped (up to skip limit of 100)

### 4. Batch Job Statistics

#### BatchJobStatsListener

**Purpose**: Captures and persists comprehensive statistics for each Spring Batch job execution.

**Location**: `com.transaction.batch.worker.batch.BatchJobStatsListener`

**Functionality**:
- Listens to job start and completion events
- Collects metrics: read count, write count, skip count, duration
- Persists statistics to `BATCH_JOB_STATS` table
- Uses independent transaction (`@Transactional(propagation = REQUIRES_NEW)`)

**Statistics Tracked**:
- Job Execution ID
- Job Instance ID  
- Job Name
- Status (COMPLETED, FAILED, etc.)
- Start and End Time
- Duration
- Read Count (records processed)
- Write Count (records inserted)
- Skip Count (invalid records)
- Exit Code and Message
- Partition metadata (bucket, key, byte range)

#### BatchJobStatsRepository

**Purpose**: Database operations for job statistics persistence.

**Location**: `com.transaction.batch.worker.repository.BatchJobStatsRepository`

**Key Feature**: Uses `@Transactional(propagation = REQUIRES_NEW)` to ensure stats are saved even if main job transaction fails.

#### TransactionItemWriter

**Purpose**: Spring Batch ItemWriter that performs high-performance batch inserts using JdbcTemplate.

**Location**: `com.transaction.batch.worker.batch.TransactionItemWriter`

**Functionality**:
- Uses JdbcTemplate with batch PreparedStatements
- Commits chunks of 200 records
- Direct SQL execution (no ORM overhead)
- 2-3x faster than JPA for bulk inserts

**Implementation**:
```java
jdbcTemplate.batchUpdate(INSERT_SQL, new BatchPreparedStatementSetter() {
    @Override
    public void setValues(PreparedStatement ps, int i) throws SQLException {
        Transaction transaction = transactions.get(i);
        ps.setString(1, transaction.getTransactionId());
        ps.setString(2, transaction.getCustomerId());
        // ... set remaining fields
    }
    
    @Override
    public int getBatchSize() {
        return transactions.size();
    }
});
```

#### TransactionSkipListener

**Purpose**: Logs detailed information about skipped records during batch processing.

**Location**: `com.transaction.batch.worker.batch.TransactionSkipListener`

**Functionality**:
- Logs errors during READ, PROCESS, and WRITE phases
- Provides record details for troubleshooting
- Tracks skip count (max 100 per job)

### 4. Data Models

#### PartitionData
```java
public class PartitionData implements Serializable {
    private String bucketName;      // S3 bucket name
    private String key;             // S3 object key
    private long startByte;         // Start byte position
    private long endByte;           // End byte position
    private int partitionNumber;    // Logical partition identifier
    private String jobExecutionId;  // Job correlation ID
}
```

#### Transaction
```java
public class Transaction {
    private String transactionId;        // Primary key
    private String customerId;           // Customer identifier
    private String transNum;             // Transaction number
    private LocalDate transactionDate;   // Transaction date
    private BigDecimal withdrawalAmount; // Withdrawal amount
    private BigDecimal depositAmount;    // Deposit amount
    private String transactionType;      // Transaction type
    private BigDecimal balance;          // Account balance
}
```

### 5. Configuration Components

#### KafkaConsumerConfig

**Purpose**: Configures Kafka consumer for reliable message processing.

**Key Configuration**:
```java
// Manual acknowledgment for reliability
configProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

// Process one message at a time
configProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);

// Longer timeout for processing
configProps.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300000);

// JSON deserializer configuration
configProps.put(JsonDeserializer.TRUSTED_PACKAGES, "com.transaction.batch.worker.model");
```

#### AwsConfig

**Purpose**: Configures AWS S3 client for downloading files.

```java
@Bean
public S3Client s3Client() {
    return S3Client.builder()
        .region(Region.of(awsRegion))
        .build();
}
```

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

### 2. S3 Download Request
```http
GET /transaction-data/transactions/large-file.csv HTTP/1.1
Host: s3.ap-south-1.amazonaws.com
Range: bytes=1000000-2000000
Authorization: AWS4-HMAC-SHA256 ...
```

### 3. CSV Data Processing
```csv
customerId#trans_num#transaction_id#transaction_date#withdrawal_amount#deposit_amount#transaction_type#balance
673440#245894#MGEIQ3RW9Q#2021-12-23#4459.12#3011.44#CREDIT#70945.54
401004#747963#Q2M88DH64S#2022-11-11#8775.47#1224.05#DEBIT#41002.02
```

### 4. Database Insert
```sql
INSERT INTO TRANSACTION 
(TRANSACTION_ID, CUSTOMER_ID, TRANS_NUM, TRANSACTION_DATE, 
 WITHDRAWAL_AMOUNT, DEPOSIT_AMOUNT, TRANSACTION_TYPE, BALANCE)
VALUES 
('TX12345', 'CUST001', 'TXN001', DATE '2024-01-15', 
 100.00, 0.00, 'WITHDRAWAL', 1500.00)
```

## Error Handling Strategies

### 1. Kafka Message Processing Errors
- **Strategy**: Don't acknowledge failed messages
- **Result**: Kafka will redeliver the message
- **Configuration**: Retry count managed by Kafka consumer settings

### 2. S3 Download Errors
- **Common Issues**: Network timeouts, access denied, object not found
- **Strategy**: Log error and throw exception to trigger message retry
- **Retry Logic**: Handled by Kafka message redelivery

### 3. CSV Parsing Errors
- **Strategy**: Skip invalid records (up to 100 per job via Spring Batch skip limit)
- **Invalid Records**: Logged with detailed information via TransactionSkipListener
- **Partial Success**: Save valid records even if some fail

### 4. Database Errors
- **Strategy**: Transaction rollback for chunk and retry
- **Connection Issues**: HikariCP handles connection recovery
- **Constraint Violations**: Logged and may require manual intervention

## Performance Considerations

### Batch Processing
```yaml
# Spring Batch chunk size - commits every 200 records
chunk: 200

# HikariCP connection pool settings
spring:
  datasource:
    hikari:
      maximum-pool-size: 10     # Max 10 connections
      minimum-idle: 2           # Keep 2 connections idle
      connection-timeout: 30000 # 30 second timeout
```

### JdbcTemplate Batch Inserts
- Uses native JDBC batch statements
- 2-3x faster than JPA/Hibernate
- Minimal memory overhead
- Direct SQL execution

### Memory Management
- CSV records streamed from S3 (not loaded into memory)
- Spring Batch processes in chunks of 200
- No large collections held in memory
- Efficient for large files

## Monitoring Endpoints

### Health Check
```http
GET /actuator/health
```

Response:
```json
{
  "status": "UP",
  "components": {
    "db": {"status": "UP"},
    "kafka": {"status": "UP"}
  }
}
```

### Application Info
```http
GET /actuator/info
```

## Logging Configuration

### Log Levels
```yaml
logging:
  level:
    com.transaction.batch.worker: DEBUG
    org.springframework.kafka: INFO
    org.springframework.batch: INFO
```

### Key Log Messages

#### Successful Processing
```
INFO  - Received partition data: partition=5, bytes=1000000-2000000, file=s3://bucket/file.csv
INFO  - Starting batch job for partition 5
INFO  - Writing 200 transactions to database using JDBC batch
INFO  - Batch job completed for partition 5 with status: COMPLETED
INFO  - Successfully processed partition 5 for file file.csv using Spring Batch
```

#### Error Conditions
```
ERROR - Skipped record during PROCESS phase. Record: [CUST123, TXN456, TX789, invalid-date, ...] | Error: Invalid date format...
```
ERROR - Failed to process partition 5 for file s3://bucket/file.csv: Connection timeout
WARN  - Invalid date format in record 123 of partition 5: 2024-13-45
WARN  - Skipping incomplete record 456 in partition 5: expected 8 fields, got 6
```

## Testing

### Unit Tests
- Located in `src/test/java`
- Test individual service methods
- Mock external dependencies (S3, Kafka, Database)

### Integration Tests
- Test complete message processing flow
- Use embedded Kafka and H2 database
- Verify end-to-end functionality

### Example Test Data
```java
PartitionData testData = new PartitionData(
    "test-bucket",
    "test-file.csv", 
    0L,
    1000L,
    1,
    "test-job-123"
);
```

## Security Considerations

### AWS Credentials
- Never hardcode in application.yml
- Use IAM roles for EC2 deployment
- Environment variables for local development

### Database Credentials
- Use encrypted configuration in production
- Consider using AWS Secrets Manager or similar

### Kafka Security
- Configure SASL/SSL if required
- Use proper authentication mechanisms