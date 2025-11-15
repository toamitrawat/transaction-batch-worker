# Transaction Batch Worker - Monitoring Guide

## Overview

This guide covers monitoring, observability, and operational aspects of the Transaction Batch Worker application.

## Application Metrics

### Performance Metrics

#### Processing Throughput
- **Concurrent Jobs**: Up to 3 batch jobs running in parallel
- **Records per partition**: Tracked in BATCH_JOB_STATS table
- **Processing time**: Job duration from start to completion
- **Database save time**: Chunk commit time (every 200 records)
- **Job Launch Delay**: 50ms staggered delay to prevent ORA-08177

```
INFO  - Batch job launched for partition 0 with execution ID: 45
INFO  - Batch job launched for partition 1 with execution ID: 46  
INFO  - Batch job launched for partition 2 with execution ID: 47
INFO  - Job completed with status: COMPLETED - Read: 773777, Written: 773777
INFO  - Successfully saved stats for job execution ID: 45 - Rows inserted: 1
```

#### Resource Utilization
- **Memory usage**: JVM heap and non-heap memory
- **Database connections**: Active and idle connections
- **Kafka consumer lag**: Messages waiting to be processed

### Error Metrics

#### Processing Errors
- **Failed partitions**: Partitions that failed to process completely
- **Invalid records**: CSV records that failed validation
- **Database errors**: Constraint violations and connection issues

```
WARN  - Invalid date format in record 123 of partition 5: 2024-13-45
ERROR - Failed to process partition 5: Connection timeout
```

## Logging Configuration

### Production Logging Setup

Create `logback-spring.xml` for structured logging:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<configuration>
    <!-- Console appender for development -->
    <appender name="CONSOLE" class="ch.qos.logback.core.ConsoleAppender">
        <encoder>
            <pattern>%d{HH:mm:ss.SSS} [%thread] %-5level %logger{36} - %msg%n</pattern>
        </encoder>
    </appender>
    
    <!-- File appender for production -->
    <appender name="FILE" class="ch.qos.logback.core.rolling.RollingFileAppender">
        <file>logs/transaction-worker.log</file>
        <rollingPolicy class="ch.qos.logback.core.rolling.TimeBasedRollingPolicy">
            <fileNamePattern>logs/transaction-worker.%d{yyyy-MM-dd}.%i.gz</fileNamePattern>
            <maxFileSize>100MB</maxFileSize>
            <maxHistory>30</maxHistory>
            <totalSizeCap>10GB</totalSizeCap>
        </rollingPolicy>
        <encoder>
            <pattern>%d{yyyy-MM-dd HH:mm:ss.SSS} [%thread] %-5level %logger{36} - %msg%n</pattern>
        </encoder>
    </appender>
    
    <!-- Error file appender -->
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
    
    <!-- Application-specific loggers -->
    <logger name="com.transaction.batch.worker" level="INFO" additivity="false">
        <appender-ref ref="CONSOLE"/>
        <appender-ref ref="FILE"/>
        <appender-ref ref="ERROR_FILE"/>
    </logger>
    
    <!-- Framework loggers -->
    <logger name="org.springframework.kafka" level="WARN"/>
    <logger name="org.hibernate.SQL" level="WARN"/>
    <logger name="org.springframework.transaction" level="WARN"/>
    
    <root level="INFO">
        <appender-ref ref="CONSOLE"/>
        <appender-ref ref="FILE"/>
    </root>
</configuration>
```

### Log Analysis Patterns

#### Successful Processing Pattern
```bash
grep "Successfully processed" logs/transaction-worker.log | tail -10
```

#### Error Analysis
```bash
# Find all errors
grep "ERROR" logs/transaction-worker.log | tail -20

# Find specific error types
grep "Failed to process partition" logs/transaction-worker.log
grep "Invalid.*format" logs/transaction-worker.log
grep "ORA-08177" logs/transaction-worker.log  # Serialization errors
grep "Batch job execution failed" logs/transaction-worker.log
```

### Batch Job Statistics Monitoring

#### Query Job Statistics
```sql
-- Recent job executions
SELECT job_execution_id, job_name, status, 
       start_time, end_time, duration_seconds,
       read_count, write_count, skip_count
FROM batch_job_stats
ORDER BY start_time DESC
FETCH FIRST 20 ROWS ONLY;

-- Failed jobs
SELECT job_execution_id, status, exit_message, 
       bucket_name, file_key, byte_range
FROM batch_job_stats
WHERE status = 'FAILED'
ORDER BY start_time DESC;

-- Performance metrics
SELECT 
    AVG(duration_seconds) as avg_duration,
    AVG(read_count) as avg_records,
    AVG(read_count / NULLIF(duration_seconds, 0)) as avg_records_per_second
FROM batch_job_stats
WHERE status = 'COMPLETED'
    AND start_time > SYSDATE - 1;  -- Last 24 hours
```

## Health Monitoring

### Spring Boot Actuator Setup

Add to `application.yml`:

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics,prometheus
  endpoint:
    health:
      show-details: always
  metrics:
    export:
      prometheus:
        enabled: true
```

### Health Endpoints

#### Application Health
```bash
curl http://localhost:8085/actuator/health
```

Response:
```json
{
  "status": "UP",
  "components": {
    "db": {
      "status": "UP",
      "details": {
        "database": "Oracle",
        "validationQuery": "SELECT 1 FROM DUAL"
      }
    },
    "kafka": {
      "status": "UP"
    },
    "diskSpace": {
      "status": "UP",
      "details": {
        "total": 499963174912,
        "free": 91943432192,
        "threshold": 10485760
      }
    }
  }
}
```

#### Application Info
```bash
curl http://localhost:8085/actuator/info
```

### Custom Health Indicators

Create custom health checks:

```java
@Component
public class S3HealthIndicator implements HealthIndicator {
    
    private final S3Client s3Client;
    
    @Override
    public Health health() {
        try {
            // Test S3 connectivity
            s3Client.listBuckets();
            return Health.up()
                .withDetail("s3", "Connection successful")
                .build();
        } catch (Exception e) {
            return Health.down()
                .withDetail("s3", "Connection failed: " + e.getMessage())
                .build();
        }
    }
}
```

## Prometheus Metrics

### Enable Metrics Collection

Add dependency to `pom.xml`:

```xml
<dependency>
    <groupId>io.micrometer</groupId>
    <artifactId>micrometer-registry-prometheus</artifactId>
</dependency>
```

### Key Metrics

#### Application Metrics
- `kafka_consumer_lag_total`: Consumer lag per partition
- `database_connection_active`: Active database connections
- `partition_processing_duration_seconds`: Time to process partitions
- `transaction_records_processed_total`: Total records processed

#### JVM Metrics
- `jvm_memory_used_bytes`: Memory usage
- `jvm_gc_pause_seconds`: Garbage collection metrics
- `jvm_threads_live_threads`: Thread count

#### System Metrics
- `system_cpu_usage`: CPU utilization
- `disk_free_bytes`: Available disk space

### Prometheus Configuration

`prometheus.yml`:
```yaml
global:
  scrape_interval: 15s

scrape_configs:
  - job_name: 'transaction-worker'
    static_configs:
      - targets: ['localhost:8085']
    metrics_path: '/actuator/prometheus'
    scrape_interval: 10s
```

## Grafana Dashboards

### Worker Performance Dashboard

Key panels:
1. **Processing Rate**: Records processed per minute
2. **Consumer Lag**: Kafka consumer lag over time
3. **Error Rate**: Failed partitions per hour
4. **Database Connections**: Active/idle connection pool status
5. **Memory Usage**: JVM heap and non-heap memory
6. **Processing Time**: Average partition processing duration

### Sample Grafana Queries

#### Processing Rate
```promql
rate(transaction_records_processed_total[5m])
```

#### Consumer Lag
```promql
kafka_consumer_lag_total{group="transaction-workers"}
```

#### Error Rate
```promql
rate(partition_processing_errors_total[5m])
```

#### Memory Usage
```promql
jvm_memory_used_bytes{area="heap"} / jvm_memory_max_bytes{area="heap"} * 100
```

## Alerting

### Critical Alerts

#### High Consumer Lag
```yaml
- alert: HighConsumerLag
  expr: kafka_consumer_lag_total > 1000
  for: 5m
  labels:
    severity: warning
  annotations:
    summary: "High Kafka consumer lag"
    description: "Consumer lag is {{ $value }} messages"
```

#### Processing Failures
```yaml
- alert: HighErrorRate
  expr: rate(partition_processing_errors_total[5m]) > 0.1
  for: 2m
  labels:
    severity: critical
  annotations:
    summary: "High partition processing error rate"
    description: "Error rate is {{ $value }} per second"
```

#### Database Connection Issues
```yaml
- alert: DatabaseConnectionsLow
  expr: database_connection_active / database_connection_max > 0.8
  for: 5m
  labels:
    severity: warning
  annotations:
    summary: "Database connection pool nearly exhausted"
```

### Warning Alerts

#### Memory Usage
```yaml
- alert: HighMemoryUsage
  expr: jvm_memory_used_bytes{area="heap"} / jvm_memory_max_bytes{area="heap"} > 0.8
  for: 10m
  labels:
    severity: warning
  annotations:
    summary: "High memory usage"
```

#### Slow Processing
```yaml
- alert: SlowProcessing
  expr: partition_processing_duration_seconds > 60
  for: 5m
  labels:
    severity: warning
  annotations:
    summary: "Partition processing taking too long"
```

## Operational Procedures

### Daily Monitoring Checklist

1. **Check Application Health**
   ```bash
   curl -s http://localhost:8085/actuator/health | jq '.status'
   ```

2. **Monitor Consumer Lag**
   ```bash
   kafka-consumer-groups.sh --bootstrap-server localhost:29092 \
     --describe --group transaction-workers
   ```

3. **Review Error Logs**
   ```bash
   grep -c "ERROR" logs/transaction-worker.log
   tail -50 logs/errors.log
   ```

4. **Check Processing Stats**
   ```bash
   grep "Successfully processed" logs/transaction-worker.log | \
     tail -10 | awk '{sum+=$7} END {print "Average records:", sum/NR}'
   ```

### Weekly Review

1. **Performance Trends**: Review processing throughput over time
2. **Error Analysis**: Categorize and analyze error patterns
3. **Resource Usage**: Check memory, CPU, and database trends
4. **Capacity Planning**: Assess if scaling is needed

### Alerting Integration

#### Slack Integration
```yaml
receivers:
  - name: 'slack-alerts'
    slack_configs:
      - api_url: 'YOUR_SLACK_WEBHOOK_URL'
        channel: '#alerts'
        title: 'Transaction Worker Alert'
        text: '{{ range .Alerts }}{{ .Annotations.summary }}{{ end }}'
```

#### Email Integration
```yaml
receivers:
  - name: 'email-alerts'
    email_configs:
      - to: 'ops-team@company.com'
        subject: 'Transaction Worker Alert'
        body: '{{ range .Alerts }}{{ .Annotations.description }}{{ end }}'
```

## Troubleshooting Monitoring Issues

### Metrics Not Appearing
1. Verify Actuator endpoints are enabled
2. Check if Prometheus is scraping the correct endpoint
3. Verify network connectivity between services

### High Memory Usage
1. Check for memory leaks in logs
2. Analyze heap dump if available
3. Consider increasing heap size or optimizing batch sizes

### Dashboard Issues
1. Verify Prometheus data source in Grafana
2. Check query syntax and metric names
3. Ensure time ranges are appropriate

This monitoring setup provides comprehensive observability into the Transaction Batch Worker application, enabling proactive issue detection and performance optimization.