# Transaction Batch Worker - Troubleshooting Guide

## Common Issues and Solutions

### 1. Application Startup Issues

#### Problem: Application fails to start with database connection error
```
Error creating bean with name 'entityManagerFactory': 
Cannot determine embedded database driver class for database type NONE
```

**Causes & Solutions**:

1. **Oracle Driver Missing**
   ```xml
   <!-- Add to pom.xml -->
   <dependency>
       <groupId>com.oracle.database.jdbc</groupId>
       <artifactId>ojdbc11</artifactId>
       <scope>runtime</scope>
   </dependency>
   ```

2. **Incorrect Database URL**
   ```yaml
   # Check application.yml
   spring:
     datasource:
       url: jdbc:oracle:thin:@localhost:1521/XEPDB1  # Verify host, port, service
       username: amit
       password: Welcome123
   ```

3. **Database Not Running**
   ```bash
   # Check Oracle status
   sudo systemctl status oracle-xe-21c
   
   # Start if needed
   sudo systemctl start oracle-xe-21c
   ```

#### Problem: Kafka connection failure
```
org.apache.kafka.common.errors.TimeoutException: 
Failed to update metadata after 60000 ms
```

**Solutions**:

1. **Check Kafka Service**
   ```bash
   # Verify Kafka is running
   sudo systemctl status kafka
   
   # Check if port is listening
   netstat -tlnp | grep 29092
   ```

2. **Verify Bootstrap Servers**
   ```yaml
   spring:
     kafka:
       bootstrap-servers: localhost:29092  # Verify host:port
   ```

3. **Test Connection**
   ```bash
   # Test Kafka connectivity
   kafka-topics.sh --bootstrap-server localhost:29092 --list
   ```

### 2. Message Processing Issues

#### Problem: Messages received but not processing
```
INFO  - Received partition data: partition=1, bytes=0-1000000, file=s3://bucket/file.csv
ERROR - Failed to process partition 1: Access Denied
```

**Causes & Solutions**:

1. **AWS Credentials Issue**
   ```bash
   # Check AWS credentials
   aws sts get-caller-identity
   
   # Configure if needed
   aws configure
   
   # Or set environment variables
   export AWS_ACCESS_KEY_ID=your_key
   export AWS_SECRET_ACCESS_KEY=your_secret
   ```

2. **S3 Permissions**
   ```json
   {
     "Version": "2012-10-17",
     "Statement": [
       {
         "Effect": "Allow",
         "Action": [
           "s3:GetObject",
           "s3:GetObjectVersion"
         ],
         "Resource": "arn:aws:s3:::your-bucket/*"
       }
     ]
   }
   ```

3. **Incorrect AWS Region**
   ```yaml
   aws:
     region: ap-south-1  # Must match S3 bucket region
   ```

#### Problem: CSV parsing errors
```
WARN  - Invalid date format in record 123 of partition 5: 2024-13-45
WARN  - Skipping incomplete record 456 in partition 5: expected 8 fields, got 6
```

**Solutions**:

1. **Check CSV Format**
   ```csv
   # Expected format:
   customerId,transNum,transactionId,transactionDate,withdrawalAmount,depositAmount,transactionType,balance
   CUST001,TXN001,TX12345,2024-01-15,100.00,0.00,WITHDRAWAL,1500.00
   ```

2. **Validate Date Format**
   - Must be `yyyy-MM-dd`
   - Check for invalid dates like `2024-13-45`

3. **Check Field Count**
   - Each record must have exactly 8 fields
   - Check for missing commas or extra fields

#### Problem: ORA-08177 Serialization Error
```
ERROR - Batch job execution failed for partition 0: PreparedStatementCallback; 
uncategorized SQLException for SQL [INSERT INTO BATCH_JOB_INSTANCE...]; 
SQL state [72000]; error code [8177]; 
ORA-08177: can't serialize access for this transaction
```

**Cause**: Multiple Spring Batch jobs trying to INSERT into metadata tables simultaneously with SERIALIZABLE isolation level.

**Solutions**:

1. **Custom JobRepository with READ_COMMITTED** (Already Implemented)
   ```java
   @Bean
   @Primary
   public JobRepository jobRepository() throws Exception {
       JobRepositoryFactoryBean factory = new JobRepositoryFactoryBean();
       factory.setIsolationLevelForCreate("ISOLATION_READ_COMMITTED");
       // ... configuration
   }
   ```

2. **Synchronized Job Launch** (Already Implemented)
   ```java
   synchronized (jobLaunchLock) {
       jobExecution = asyncJobLauncher.run(transactionProcessingJob, jobParameters);
       Thread.sleep(50); // Allow DB transaction to complete
   }
   ```

3. **Unique Job Parameters** (Already Implemented)
   ```java
   String uniqueJobId = jobExecutionId + "-partition-" + partitionNumber;
   ```

#### Problem: Database constraint violations
```
ERROR - Error processing partition 1: 
ORA-00001: unique constraint (AMIT.SYS_C007234) violated
```

**Solutions**:

1. **Duplicate Transaction IDs**
   ```sql
   -- Check for duplicates
   SELECT TRANSACTION_ID, COUNT(*) 
   FROM TRANSACTION 
   GROUP BY TRANSACTION_ID 
   HAVING COUNT(*) > 1;
   
   -- Clean up if needed
   DELETE FROM TRANSACTION 
   WHERE ROWID NOT IN (
     SELECT MIN(ROWID) 
     FROM TRANSACTION 
     GROUP BY TRANSACTION_ID
   );
   ```

2. **Review Data Source**
   - Check if master application is sending duplicate partitions
   - Verify CSV file doesn't have duplicate transaction IDs

### 3. Performance Issues

#### Problem: Slow processing speed
```
INFO  - Successfully processed 100 transactions from partition 1
# Taking too long per partition
```

**Solutions**:

1. **Database Connection Pool**
   ```yaml
   spring:
     datasource:
       hikari:
         maximum-pool-size: 20      # Increase if needed
         minimum-idle: 5
         connection-timeout: 30000
   ```

2. **JPA Batch Settings**
   ```yaml
   spring:
     jpa:
       properties:
         hibernate:
           jdbc:
             batch_size: 100        # Increase batch size
           order_inserts: true
           order_updates: true
   ```

3. **Kafka Consumer Tuning**
   ```yaml
   spring:
     kafka:
       consumer:
         properties:
           max.poll.records: 5      # Process more messages per poll
           fetch.min.bytes: 1024    # Fetch more data per request
   ```

#### Problem: Memory issues
```
java.lang.OutOfMemoryError: Java heap space
```

**Solutions**:

1. **Increase Heap Size**
   ```bash
   java -Xmx4g -Xms2g -jar transaction-batch-worker-1.0.0.jar
   ```

2. **Review Batch Sizes**
   ```yaml
   spring:
     jpa:
       properties:
         hibernate:
           jdbc:
             batch_size: 50         # Reduce if memory constrained
   ```

3. **Monitor Memory Usage**
   ```bash
   # Add JVM monitoring flags
   java -XX:+PrintGCDetails -XX:+PrintGCTimeStamps -jar app.jar
   ```

### 4. Kafka Consumer Issues

#### Problem: Consumer lag increasing
```
# Check consumer lag
kafka-consumer-groups.sh --bootstrap-server localhost:29092 \
  --describe --group transaction-workers

# Shows high LAG values
```

**Solutions**:

1. **Scale Workers**
   ```bash
   # Run additional worker instances
   java -jar app.jar --server.port=8086
   java -jar app.jar --server.port=8087
   ```

2. **Optimize Processing**
   - Reduce database batch size for faster commits
   - Increase connection pool size
   - Check for blocking operations

3. **Increase Partitions**
   ```bash
   # Increase topic partitions (if possible)
   kafka-topics.sh --alter --topic amit-transaction-partitions \
     --partitions 6 --bootstrap-server localhost:29092
   ```

#### Problem: Consumer group rebalancing frequently
```
INFO  - (Re-)joining group transaction-workers
INFO  - Successfully joined group transaction-workers with generation 123
```

**Solutions**:

1. **Increase Session Timeout**
   ```yaml
   spring:
     kafka:
       consumer:
         properties:
           session.timeout.ms: 60000     # Increase from default
           heartbeat.interval.ms: 20000  # 1/3 of session timeout
   ```

2. **Optimize Processing Time**
   ```yaml
   spring:
     kafka:
       consumer:
         properties:
           max.poll.interval.ms: 600000  # 10 minutes for processing
   ```

### 5. Monitoring and Debugging

#### Enable Debug Logging
```yaml
logging:
  level:
    com.transaction.batch.worker: DEBUG
    org.springframework.kafka: DEBUG
    org.hibernate.SQL: DEBUG
    org.springframework.transaction: DEBUG
```

#### Monitor Database Connections
```sql
-- Check active connections
SELECT 
  username,
  machine,
  program,
  status
FROM v$session 
WHERE username = 'AMIT';

-- Check connection pool metrics
SELECT 
  pool_name,
  pool_size,
  borrowed_connections,
  available_connections
FROM connection_pool_stats;
```

#### Monitor Kafka Consumer
```bash
# Check consumer group status
kafka-consumer-groups.sh --bootstrap-server localhost:29092 \
  --describe --group transaction-workers

# Monitor topic
kafka-console-consumer.sh --topic amit-transaction-partitions \
  --bootstrap-server localhost:29092 --from-beginning
```

## Error Code Reference

| Error Pattern | Likely Cause | Solution |
|---------------|--------------|----------|
| `Connection refused` | Service not running | Start Kafka/Oracle service |
| `Access Denied (S3)` | AWS credentials/permissions | Check IAM permissions |
| `ORA-00001` | Duplicate primary key | Check for duplicate data |
| `TimeoutException` | Network/processing timeout | Increase timeout settings |
| `OutOfMemoryError` | Insufficient heap | Increase JVM memory |
| `ClassNotFoundException` | Missing dependency | Check Maven dependencies |

## Health Check Commands

```bash
# Check application health
curl http://localhost:8085/actuator/health

# Check if port is listening
netstat -tlnp | grep 8085

# Check Java process
ps aux | grep transaction-batch-worker

# Check application logs
tail -f logs/application.log

# Monitor system resources
top -p $(pgrep -f transaction-batch-worker)
```

## Emergency Procedures

### Stop Processing (Graceful)
```bash
# Send SIGTERM to allow graceful shutdown
kill -TERM $(pgrep -f transaction-batch-worker)
```

### Force Stop
```bash
# Force kill if graceful shutdown fails
kill -9 $(pgrep -f transaction-batch-worker)
```

### Reset Consumer Offset (Emergency)
```bash
# Reset to beginning (use with caution)
kafka-consumer-groups.sh --bootstrap-server localhost:29092 \
  --group transaction-workers --reset-offsets --to-earliest \
  --topic amit-transaction-partitions --execute
```

### Database Recovery
```sql
-- Check transaction count
SELECT COUNT(*) FROM TRANSACTION;

-- Check for problematic records
SELECT * FROM TRANSACTION WHERE TRANSACTION_DATE IS NULL;

-- Backup before cleanup
CREATE TABLE TRANSACTION_BACKUP AS SELECT * FROM TRANSACTION;
```

## Getting Help

When reporting issues, include:

1. **Application logs** (with DEBUG level enabled)
2. **System configuration** (Java version, OS, memory)
3. **External service status** (Kafka, Oracle, S3)
4. **Error messages** (full stack traces)
5. **Steps to reproduce** the issue

Use the GitHub issue template and provide all requested information for faster resolution.