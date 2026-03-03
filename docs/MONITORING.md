# Transaction Batch Worker - Monitoring Guide

## Overview

This guide covers monitoring, observability, and operational aspects of the Transaction Batch Worker application.

Note: The application uses **custom REST endpoints** — Spring Boot Actuator is not included as a dependency.

---

## REST API Monitoring Endpoints

| Endpoint | Description |
|----------|-------------|
| `GET /api/health` | Health check — returns `{"status":"UP"}` |
| `GET /api/info` | Application name and version |
| `GET /api/stats` | All batch job statistics from `BATCH_JOB_STATS` |
| `GET /api/stats/{jobExecutionId}` | Stats for a specific job execution |
| `GET /api/stats/file/{fileName}` | Aggregated stats per S3 file (with `runningPartitions` + `IN_PROGRESS` status) |
| `GET /api/jobs/running` | Count and details of currently running job executions |
| `GET /api/jobs/failed` | List failed jobs |
| `POST /api/jobs/restart/{jobExecutionId}` | Restart a failed job |

```bash
# Health check
curl http://localhost:8085/api/health

# Is anything running right now?
curl http://localhost:8085/api/jobs/running | jq '{running: .runningJobCount}'

# All stats (pipe through jq for readability)
curl http://localhost:8085/api/stats | jq .

# Full status for a specific file (shows IN_PROGRESS while running)
curl http://localhost:8085/api/stats/file/large-transactions.csv
```

---

## Application Metrics

### Processing Throughput

- **Concurrent jobs**: Up to 3 batch jobs running in parallel (one per Kafka listener thread)
- **Records per chunk**: 200 (committed to Oracle per transaction)
- **ACK timing**: Kafka offset ACKed only after confirmed `COMPLETED` status
- **DLT**: Permanently failing messages published to `amit-transaction-partitions.DLT` after 4 attempts

```
INFO  - Starting batch job for partition 0
INFO  - Starting batch job for partition 1
INFO  - Starting batch job for partition 2
INFO  - Batch job completed successfully for partition 0 (executionId=45)
INFO  - Acknowledged Kafka message for partition 0
INFO  - Batch job completed successfully for partition 1 (executionId=46)
INFO  - Acknowledged Kafka message for partition 1
```

### In-Progress Visibility

```bash
# Global: is anything running?
curl http://localhost:8085/api/jobs/running
# → runningJobCount: 15  (still processing)
# → runningJobCount: 0   (batch complete — check file stats)

# Per-file: mid-run status
curl http://localhost:8085/api/stats/file/transactions_2024.csv
# overallStatus: IN_PROGRESS    ← set while runningPartitions > 0
# runningPartitions: 15         ← from BATCH_JOB_EXECUTION STATUS=STARTED
# completedPartitions: 75
# failedPartitions: 5
# partitionCount: 80            ← terminal only (BATCH_JOB_STATS rows)

# Per-file: after completion
# overallStatus: COMPLETED | PARTIAL_FAILURE | FAILED
# runningPartitions: 0
```

### Error Metrics

- **DLT messages**: Count messages in `amit-transaction-partitions.DLT`
- **Skipped records**: `skip_count` column in `BATCH_JOB_STATS`; also logged by `TransactionSkipListener`
- **Oracle errors**: `ERR$_TRANSACTION` table for constraint violations; per-job delta in `BATCH_JOB_STATS`
- **Failed jobs**: `status = 'FAILED'` rows in `BATCH_JOB_STATS`

---

## Database Monitoring

### BATCH_JOB_STATS Queries

```sql
-- Recent job executions (last 20)
SELECT job_execution_id, status, duration_seconds,
       read_count, write_count, skip_count,
       partition_number, file_key, byte_range
FROM batch_job_stats
ORDER BY start_time DESC
FETCH FIRST 20 ROWS ONLY;

-- Failed jobs requiring attention
SELECT job_execution_id, status, exit_message,
       bucket_name, file_key, byte_range, partition_number
FROM batch_job_stats
WHERE status = 'FAILED'
ORDER BY start_time DESC;

-- Performance metrics (last 24 hours)
SELECT
    COUNT(*)                                          AS total_jobs,
    AVG(duration_seconds)                             AS avg_duration_sec,
    MAX(duration_seconds)                             AS max_duration_sec,
    SUM(read_count)                                   AS total_records_read,
    SUM(write_count)                                  AS total_records_written,
    SUM(skip_count)                                   AS total_skipped,
    AVG(read_count / NULLIF(duration_seconds, 0))     AS avg_records_per_sec
FROM batch_job_stats
WHERE status = 'COMPLETED'
  AND start_time > SYSDATE - 1;

-- Oracle constraint violation errors per job
SELECT job_execution_id, file_key, partition_number,
       oracle_error_count
FROM batch_job_stats
WHERE oracle_error_count > 0
ORDER BY start_time DESC;
```

### Spring Batch Metadata Tables

```sql
-- All job executions with status
SELECT bje.job_execution_id, bji.job_name,
       bje.start_time, bje.end_time,
       bje.status, bje.exit_code
FROM batch_job_execution bje
JOIN batch_job_instance bji ON bje.job_instance_id = bji.job_instance_id
ORDER BY bje.start_time DESC;

-- Step-level metrics for a specific job
SELECT step_name, read_count, write_count,
       filter_count, read_skip_count, write_skip_count,
       process_skip_count, rollback_count, exit_code
FROM batch_step_execution
WHERE job_execution_id = :jobExecutionId;
```

### Oracle Error Table

```sql
-- Constraint violations routed by LOG ERRORS
SELECT ora_err_number$, ora_err_mesg$, ora_err_timestamp$,
       transaction_id, customer_id
FROM err$_transaction
ORDER BY ora_err_timestamp$ DESC
FETCH FIRST 50 ROWS ONLY;

-- Count errors per day
SELECT TRUNC(ora_err_timestamp$) AS error_date, COUNT(*) AS error_count
FROM err$_transaction
GROUP BY TRUNC(ora_err_timestamp$)
ORDER BY error_date DESC;
```

---

## Kafka Monitoring

### Consumer Group Lag

```bash
# Main consumer group
kafka-consumer-groups.sh --bootstrap-server localhost:29092 \
  --describe --group transaction-workers-1

# DLT consumer group (should stay at lag=0 between runs)
kafka-consumer-groups.sh --bootstrap-server localhost:29092 \
  --describe --group transaction-workers-1-dlt
```

### Dead Letter Topic

```bash
# Count messages in DLT
kafka-run-class.sh kafka.tools.GetOffsetShell \
  --broker-list localhost:29092 \
  --topic amit-transaction-partitions.DLT \
  --time -1

# Inspect DLT message content
kafka-console-consumer.sh \
  --topic amit-transaction-partitions.DLT \
  --bootstrap-server localhost:29092 \
  --from-beginning \
  --property print.timestamp=true \
  --property print.offset=true
```

**DLT log pattern to watch for**:
```
ERROR - DEAD LETTER: partition message permanently failed after max retries.
        topic=amit-transaction-partitions.DLT, partition=0, offset=12, payloadBytes=256
```

---

## Logging Configuration

### Production Logging (`logback-spring.xml`)

```xml
<?xml version="1.0" encoding="UTF-8"?>
<configuration>
    <appender name="CONSOLE" class="ch.qos.logback.core.ConsoleAppender">
        <encoder>
            <pattern>%d{HH:mm:ss.SSS} [%thread] %-5level %logger{36} - %msg%n</pattern>
        </encoder>
    </appender>

    <appender name="FILE" class="ch.qos.logback.core.rolling.RollingFileAppender">
        <file>logs/transaction-batch-worker.log</file>
        <rollingPolicy class="ch.qos.logback.core.rolling.TimeBasedRollingPolicy">
            <fileNamePattern>logs/transaction-batch-worker.%d{yyyy-MM-dd}.%i.gz</fileNamePattern>
            <maxFileSize>100MB</maxFileSize>
            <maxHistory>30</maxHistory>
            <totalSizeCap>10GB</totalSizeCap>
        </rollingPolicy>
        <encoder>
            <pattern>%d{yyyy-MM-dd HH:mm:ss.SSS} [%thread] %-5level %logger{36} - %msg%n</pattern>
        </encoder>
    </appender>

    <appender name="ERROR_FILE" class="ch.qos.logback.core.rolling.RollingFileAppender">
        <file>logs/errors.log</file>
        <filter class="ch.qos.logback.classic.filter.LevelFilter">
            <level>ERROR</level>
            <onMatch>ACCEPT</onMatch>
            <onMismatch>DENY</onMismatch>
        </filter>
        <rollingPolicy class="ch.qos.logback.core.rolling.TimeBasedRollingPolicy">
            <fileNamePattern>logs/errors.%d{yyyy-MM-dd}.gz</fileNamePattern>
            <maxHistory>90</maxHistory>
        </rollingPolicy>
        <encoder>
            <pattern>%d{yyyy-MM-dd HH:mm:ss.SSS} [%thread] %-5level %logger{36} - %msg%n</pattern>
        </encoder>
    </appender>

    <logger name="com.transaction.batch.worker" level="INFO" additivity="false">
        <appender-ref ref="CONSOLE"/>
        <appender-ref ref="FILE"/>
        <appender-ref ref="ERROR_FILE"/>
    </logger>

    <logger name="org.springframework.kafka" level="WARN"/>
    <logger name="org.springframework.batch" level="INFO"/>

    <root level="INFO">
        <appender-ref ref="CONSOLE"/>
        <appender-ref ref="FILE"/>
    </root>
</configuration>
```

### Log Analysis Patterns

```bash
# Successful completions
grep "Batch job completed successfully" logs/transaction-batch-worker.log | tail -20

# Failed jobs
grep "Batch job.*non-COMPLETED" logs/transaction-batch-worker.log

# DLT events
grep "DEAD LETTER" logs/transaction-batch-worker.log

# Skipped records
grep "Skipped record during" logs/transaction-batch-worker.log | wc -l

# ORA-08177 (should be zero with current config)
grep "ORA-08177" logs/transaction-batch-worker.log

# All errors
grep "ERROR" logs/errors.log | tail -50
```

---

## Alerting

### Critical Alerts

#### DLT Messages (Action Required)
```yaml
- alert: DeadLetterMessages
  description: "Messages in DLT mean partitions failed permanently and need investigation"
  check: "kafka topic offset for amit-transaction-partitions.DLT increasing"
  severity: critical
  action: "Check logs for root cause, fix issue, republish from DLT"
```

#### Failed Batch Jobs
```yaml
- alert: FailedBatchJobs
  description: "Jobs in FAILED status in BATCH_JOB_STATS"
  check: "SELECT COUNT(*) FROM batch_job_stats WHERE status='FAILED' AND start_time > SYSDATE - 1/24"
  severity: critical
```

#### High Consumer Lag
```yaml
- alert: HighConsumerLag
  description: "Kafka consumer lag is growing — workers falling behind"
  check: "kafka-consumer-groups lag for transaction-workers-1"
  threshold: "> 100 messages"
  severity: warning
```

### Warning Alerts

#### High Skip Rate
```yaml
- alert: HighSkipRate
  description: "Many records being skipped — likely data quality issue"
  check: "SELECT AVG(skip_count) FROM batch_job_stats WHERE start_time > SYSDATE - 1"
  threshold: "> 10 average skips per job"
  severity: warning
```

#### High Oracle Error Count
```yaml
- alert: HighOracleErrors
  description: "Many records going to ERR$_TRANSACTION — possible duplicate data"
  check: "SELECT SUM(oracle_error_count) FROM batch_job_stats WHERE start_time > SYSDATE - 1"
  threshold: "> 1000 Oracle errors per day"
  severity: warning
```

---

## Operational Procedures

### Daily Monitoring Checklist

1. **Check application health**:
   ```bash
   curl -s http://localhost:8085/api/health
   ```

2. **Check for active batch jobs** (start of shift):
   ```bash
   curl -s http://localhost:8085/api/jobs/running | jq '{running: .runningJobCount}'
   ```

3. **Check for DLT messages**:
   ```bash
   grep "DEAD LETTER" logs/transaction-batch-worker.log | tail -10
   ```

4. **Monitor consumer lag**:
   ```bash
   kafka-consumer-groups.sh --bootstrap-server localhost:29092 \
     --describe --group transaction-workers-1
   ```

5. **Review error logs**:
   ```bash
   tail -50 logs/errors.log
   grep -c "ERROR" logs/transaction-batch-worker.log
   ```

6. **Check processing stats**:
   ```sql
   SELECT status, COUNT(*), AVG(duration_seconds), SUM(read_count)
   FROM batch_job_stats
   WHERE start_time > SYSDATE - 1
   GROUP BY status;
   ```

### Responding to DLT Messages

1. Check application logs for the error that caused the repeated failures
2. Fix the root cause (S3 access, DB connectivity, malformed data in master app)
3. Inspect the DLT message payload:
   ```bash
   kafka-console-consumer.sh --topic amit-transaction-partitions.DLT \
     --bootstrap-server localhost:29092 --from-beginning
   ```
4. If the message is valid and the root cause is fixed, republish to the main topic:
   ```bash
   # Read one message from DLT and republish
   kafka-console-consumer.sh --topic amit-transaction-partitions.DLT \
     --bootstrap-server localhost:29092 --from-beginning --max-messages 1 | \
   kafka-console-producer.sh --topic amit-transaction-partitions \
     --bootstrap-server localhost:29092
   ```
5. Or use the REST API to restart if the Spring Batch job was recorded:
   ```bash
   curl -X POST http://localhost:8085/api/jobs/restart/{jobExecutionId}
   ```

### Weekly Review

1. **Throughput trends**: Average `duration_seconds` and `read_count` per day
2. **Error analysis**: Classify skip reasons from `TransactionSkipListener` log entries
3. **DLT audit**: Ensure DLT messages have been reviewed and actioned
4. **ERR$_TRANSACTION cleanup**: Archive or purge old constraint violation records
5. **Capacity planning**: If consumer lag is growing, consider adding worker instances
