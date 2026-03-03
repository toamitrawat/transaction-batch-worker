# Transaction Batch Worker - Troubleshooting Guide

## Common Issues and Solutions

### 1. Application Startup Issues

#### Problem: Application fails to start with database connection error
```
Error creating bean with name 'dataSource': ...
Cannot load driver class: oracle.jdbc.OracleDriver
```

**Solutions**:

1. **Oracle Driver Missing** — add to `pom.xml`:
   ```xml
   <dependency>
       <groupId>com.oracle.database.jdbc</groupId>
       <artifactId>ojdbc11</artifactId>
       <scope>runtime</scope>
   </dependency>
   ```

2. **Incorrect Database URL**:
   ```yaml
   spring:
     datasource:
       url: jdbc:oracle:thin:@localhost:1521/XEPDB1  # verify host, port, service name
   ```

3. **Database Not Running**:
   ```bash
   sudo systemctl status oracle-xe-21c
   sudo systemctl start oracle-xe-21c
   ```

#### Problem: Kafka connection failure
```
org.apache.kafka.common.errors.TimeoutException:
Failed to update metadata after 60000 ms
```

**Solutions**:

1. **Check Kafka service**:
   ```bash
   sudo systemctl status kafka
   netstat -tlnp | grep 29092
   ```

2. **Verify bootstrap servers**:
   ```yaml
   spring:
     kafka:
       bootstrap-servers: localhost:29092
   ```

3. **Test connectivity**:
   ```bash
   kafka-topics.sh --bootstrap-server localhost:29092 --list
   ```

---

### 2. Message Processing Issues

#### Problem: Messages received but job fails with AWS Access Denied
```
ERROR - Failed to process partition 1 for file s3://bucket/file.csv: Access Denied
```

**Solutions**:

1. **Check AWS credentials**:
   ```bash
   aws sts get-caller-identity
   aws configure   # or set env vars:
   export AWS_ACCESS_KEY_ID=your_key
   export AWS_SECRET_ACCESS_KEY=your_secret
   ```

2. **Verify S3 IAM policy**:
   ```json
   {
     "Effect": "Allow",
     "Action": ["s3:GetObject", "s3:GetObjectVersion"],
     "Resource": "arn:aws:s3:::your-bucket/*"
   }
   ```

3. **AWS region mismatch**:
   ```yaml
   aws:
     region: ap-south-1   # must match the S3 bucket's region
   ```

#### Problem: CSV parsing errors — records being skipped
```
WARN  - Skipped record during PROCESS phase. Record: [...] | Error: Invalid date format
WARN  - Skipped record during PROCESS phase. Record: [...] | Error: expected 8 fields, got 6
```

**What's happening**: `TransactionItemProcessor` throws `IllegalArgumentException` for:
- Field count mismatch (`expected-field-count` in `application.yml`)
- Invalid date (must be `yyyy-MM-dd`)
- Non-empty unparseable amount field

Up to 100 skips per job are allowed; the job continues on valid records.

**Solutions**:

1. **Check CSV format** — expected with default `#` delimiter:
   ```csv
   customerId#transNum#transactionId#transactionDate#withdrawalAmount#depositAmount#transactionType#balance
   673440#245894#MGEIQ3RW9Q#2021-12-23#4459.12#3011.44#CREDIT#70945.54
   ```

2. **Adjust `expected-field-count`** if your CSV has a different column count:
   ```yaml
   csv:
     expected-field-count: 8
   ```

3. **Check `csv.delimiter`** matches the actual file delimiter.

#### Problem: ORA-08177 Serialization Error
```
ERROR - ORA-08177: can't serialize access for this transaction
        [INSERT INTO BATCH_JOB_INSTANCE...]
```

**Cause**: Spring Batch's default isolation is SERIALIZABLE; Oracle doesn't support it for DDL-style metadata inserts with concurrent writers.

**Solution (already implemented)**:

```java
// BatchConfiguration.java
factory.setIsolationLevelForCreate("ISOLATION_READ_COMMITTED");
```

This is the primary fix. If you still see this error, verify `BatchConfiguration` is loading correctly and the custom `JobRepository` bean is registered as `@Primary`.

#### Problem: Database constraint violations
```
ORA-00001: unique constraint (AMIT.SYS_C007234) violated
```

**What's happening**: Duplicate `TRANSACTION_ID` values in the CSV (or reprocessed data). These are routed to `ERR$_TRANSACTION` via `LOG ERRORS` — the job continues.

**Investigating**:
```sql
-- View rows that failed constraint checks during this run
SELECT * FROM ERR$_TRANSACTION ORDER BY ORA_ERR_TIMESTAMP$ DESC;

-- Check for duplicates in the main table
SELECT TRANSACTION_ID, COUNT(*)
FROM TRANSACTION
GROUP BY TRANSACTION_ID
HAVING COUNT(*) > 1;
```

---

### 3. Dead Letter Topic (DLT) Issues

#### Problem: Messages appearing in the DLT topic
```
ERROR - DEAD LETTER: partition message permanently failed after max retries.
        topic=amit-transaction-partitions.DLT, partition=0, offset=12, payloadBytes=256
```

**What's happening**: A Kafka message failed 4 consecutive times (1 original + 3 retries with 5s backoff) and was published to the DLT.

**Investigation steps**:

1. **Read the DLT message** to inspect the payload:
   ```bash
   kafka-console-consumer.sh \
     --topic amit-transaction-partitions.DLT \
     --bootstrap-server localhost:29092 \
     --from-beginning
   ```

2. **Check the application logs** around the time of the failure for the root cause error.

3. **Common root causes**:
   - Malformed `PartitionData` JSON (deserialization error) — check the master app
   - S3 object no longer exists
   - Oracle DB was down or unreachable during all retry attempts
   - Thread pool saturation (unlikely with default settings)

4. **Reprocess** a DLT message after the root cause is fixed:
   ```bash
   # Read from DLT and republish to the main topic
   kafka-console-consumer.sh --topic amit-transaction-partitions.DLT \
     --bootstrap-server localhost:29092 --from-beginning --max-messages 1 | \
   kafka-console-producer.sh --topic amit-transaction-partitions \
     --bootstrap-server localhost:29092
   ```

#### Problem: Too many retries / too slow retry backoff
Adjust via `application.yml`:
```yaml
kafka:
  consumer:
    retry-attempts: 3        # default: 3 retries (4 total attempts)
    retry-backoff-ms: 5000   # default: 5 seconds between retries
```

---

### 4. Performance Issues

#### Problem: Slow processing throughput
```
INFO  - Batch job completed successfully for partition 1 (executionId=45)
# but taking too long per partition
```

**Solutions**:

1. **Database connection pool** — increase if DB is the bottleneck:
   ```yaml
   spring:
     datasource:
       hikari:
         maximum-pool-size: 20
         minimum-idle: 5
   ```

2. **Scale workers** — run additional instances, each with 3 listener threads:
   ```bash
   java -jar app.jar --server.port=8086
   java -jar app.jar --server.port=8087
   ```

3. **Check ERR$_TRANSACTION** — high constraint violation counts cause extra Oracle overhead.

#### Problem: Memory issues
```
java.lang.OutOfMemoryError: Java heap space
```

**Solutions**:

1. **Increase heap**:
   ```bash
   java -Xmx4g -Xms2g -jar transaction-batch-worker-1.0.0.jar
   ```

2. **Chunk size** is 200 records — this should be memory-efficient for typical transaction records. If records are unusually large (e.g. wide columns), consider reducing chunk size in `BatchConfiguration`.

---

### 5. Kafka Consumer Issues

#### Problem: Consumer lag increasing
```bash
# Check consumer group lag
kafka-consumer-groups.sh --bootstrap-server localhost:29092 \
  --describe --group transaction-workers-1
```

**Solutions**:

1. **Add more worker instances**:
   ```bash
   java -jar app.jar --server.port=8086
   ```

2. **Increase Kafka topic partition count** (allows more parallel consumers):
   ```bash
   kafka-topics.sh --alter --topic amit-transaction-partitions \
     --partitions 6 --bootstrap-server localhost:29092
   ```

3. **Check if batch jobs are taking longer than expected** — query `BATCH_JOB_STATS`:
   ```sql
   SELECT partition_number, duration_seconds, read_count, write_count
   FROM batch_job_stats
   WHERE status = 'COMPLETED'
   ORDER BY start_time DESC
   FETCH FIRST 20 ROWS ONLY;
   ```

#### Problem: Consumer group rebalancing frequently
```
INFO  - (Re-)joining group transaction-workers-1
INFO  - Successfully joined group transaction-workers-1 with generation 123
```

**Cause**: `MAX_POLL_INTERVAL_MS` is being exceeded — the listener thread is running a batch job that takes longer than the poll interval.

**Solution** (already configured to 30 min):
```yaml
# KafkaConsumerConfig.java — already set:
configProps.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 1800000); // 30 min
configProps.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 300000);    // 5 min
configProps.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 60000);  // 1 min
```

If rebalancing still occurs, the batch job is exceeding 30 minutes. Investigate the specific job in `BATCH_JOB_STATS` and check for S3 or DB latency.

#### Problem: Kafka message stuck — never ACKed, never DLT-routed
If a job hangs indefinitely (e.g. blocked DB call), `MAX_POLL_INTERVAL_MS` will eventually expire, the consumer will be kicked from the group, and Kafka will redeliver the message. This counts as an attempt for the `DefaultErrorHandler` retry counter.

If this happens repeatedly, reduce `MAX_POLL_INTERVAL_MS` or add timeout configuration to the DB connection pool and S3 client.

---

### 6. Monitoring and Debugging

#### Enable Debug Logging
```yaml
logging:
  level:
    com.transaction.batch.worker: DEBUG
    org.springframework.kafka: DEBUG
    org.springframework.batch: DEBUG
```

#### Check Application Health
```bash
curl http://localhost:8085/api/health
# Expected: {"status":"UP"}

curl http://localhost:8085/api/info
```

#### Check In-Progress Jobs
```bash
# Is anything running right now?
curl http://localhost:8085/api/jobs/running | jq '{running: .runningJobCount}'

# Full details of active jobs
curl http://localhost:8085/api/jobs/running | jq .
```

#### Check Job Statistics
```bash
curl http://localhost:8085/api/stats | jq .

# Mid-run: overallStatus will be IN_PROGRESS; runningPartitions shows active count
curl http://localhost:8085/api/stats/file/large-file.csv
```

#### Monitor Database
```sql
-- Active Oracle sessions
SELECT username, machine, program, status
FROM v$session
WHERE username = 'AMIT';

-- Recent batch job stats
SELECT job_execution_id, status, duration_seconds,
       read_count, write_count, skip_count
FROM batch_job_stats
ORDER BY start_time DESC
FETCH FIRST 20 ROWS ONLY;

-- Failed jobs
SELECT job_execution_id, exit_message, bucket_name, file_key, byte_range
FROM batch_job_stats
WHERE status = 'FAILED'
ORDER BY start_time DESC;
```

#### Monitor Kafka Consumer
```bash
# Main consumer group
kafka-consumer-groups.sh --bootstrap-server localhost:29092 \
  --describe --group transaction-workers-1

# DLT consumer group
kafka-consumer-groups.sh --bootstrap-server localhost:29092 \
  --describe --group transaction-workers-1-dlt
```

---

## Error Code Reference

| Error Pattern | Likely Cause | Solution |
|---|---|---|
| `Connection refused` | Service not running | Start Kafka/Oracle |
| `Access Denied (S3)` | AWS credentials/permissions | Check IAM policy |
| `ORA-00001` | Duplicate primary key | Check `ERR$_TRANSACTION` table |
| `ORA-08177` | Wrong isolation level | Verify `ISOLATION_READ_COMMITTED` in `BatchConfiguration` |
| `TimeoutException` | Network/processing timeout | Increase timeout settings |
| `OutOfMemoryError` | Insufficient heap | Increase JVM memory |
| `DEAD LETTER` in logs | Permanent message failure | Check DLT topic; fix root cause; republish |
| `JobInstanceAlreadyCompleteException` | Kafka redelivery of completed partition | Normal — ACKed silently |

---

## Emergency Procedures

### Stop Processing (Graceful)
```bash
kill -TERM $(pgrep -f transaction-batch-worker)
```

### Force Stop
```bash
kill -9 $(pgrep -f transaction-batch-worker)
```

### Reset Consumer Offset (use with caution — causes reprocessing)
```bash
kafka-consumer-groups.sh --bootstrap-server localhost:29092 \
  --group transaction-workers-1 --reset-offsets --to-earliest \
  --topic amit-transaction-partitions --execute
```

### Database Recovery
```sql
-- Check record counts
SELECT COUNT(*) FROM TRANSACTION;
SELECT COUNT(*) FROM ERR$_TRANSACTION;

-- Backup before cleanup
CREATE TABLE TRANSACTION_BACKUP AS SELECT * FROM TRANSACTION;

-- Remove records inserted by a specific failed job (use with caution)
DELETE FROM TRANSACTION
WHERE TRANSACTION_ID IN (
  SELECT t.TRANSACTION_ID FROM TRANSACTION t
  -- ... add appropriate filter
);
```

---

## Getting Help

When reporting issues, include:

1. **Application logs** (DEBUG level enabled)
2. **Java version and OS** (`java -version`, `uname -a`)
3. **External service status** (Kafka, Oracle, S3)
4. **Full stack trace**
5. **Relevant `BATCH_JOB_STATS` rows** (status, exit_message, duration)
6. **DLT topic contents** if messages are being dead-lettered
