# Spring Batch Integration Guide

## Overview

The Transaction Batch Worker now integrates with Spring Batch framework to provide enhanced batch processing capabilities, job management, monitoring, and fault tolerance.

## Architecture Changes

### Before (Direct Processing)
```
Kafka Message → PartitionConsumerService → TransactionProcessingService → Database
```

### After (Spring Batch Integration)
```
Kafka Message → PartitionConsumerService → BatchJobService → Spring Batch Job → Database
                                                              ↓
                                           S3CsvItemReader → TransactionItemProcessor → TransactionItemWriter
```

## Spring Batch Components

### 1. Job Configuration (`BatchConfiguration`)

**JobRepository Configuration:**
```java
@Bean
@Primary
public JobRepository jobRepository() throws Exception {
    JobRepositoryFactoryBean factory = new JobRepositoryFactoryBean();
    factory.setDataSource(dataSource);
    factory.setTransactionManager(transactionManager);
    factory.setIsolationLevelForCreate("ISOLATION_READ_COMMITTED");
    factory.afterPropertiesSet();
    log.info("JobRepository configured with ISOLATION_READ_COMMITTED for Oracle compatibility");
    return factory.getObject();
}
```

**Job Definition:**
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

**Step Definition:**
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
            .retry(org.springframework.dao.TransientDataAccessException.class)
            .retry(org.springframework.dao.DeadlockLoserDataAccessException.class)
            .retry(org.springframework.dao.CannotAcquireLockException.class)
            .skipLimit(100)
            .skip(Exception.class)
            .noSkip(org.springframework.dao.TransientDataAccessException.class)
            .noSkip(org.springframework.dao.DeadlockLoserDataAccessException.class)
            .noSkip(org.springframework.dao.CannotAcquireLockException.class)
            .listener(transactionSkipListener)
            .build();
}
```

### 2. ItemReader (`S3CsvItemReader`)

**Purpose**: Reads CSV records from S3 byte ranges
- Downloads specific byte range from S3
- Parses CSV data using OpenCSV
- Implements Spring Batch `ItemReader<String[]>` interface

**Key Features:**
- Lazy initialization of S3 connection
- Iterator-based record reading
- **Configurable CSV delimiter** support (hash, comma, pipe, tab, etc.)
- Header row detection and skipping (configurable)
- Error handling for S3 connectivity issues

**Configuration Options:**
```yaml
csv:
  delimiter: "#"           # Change to "," for comma, "|" for pipe, etc.
  skip-header: true        # Set to false to process all rows
  expected-field-count: 8  # Adjust based on your CSV structure
```

### 3. ItemProcessor (`TransactionItemProcessor`)

**Purpose**: Transforms CSV records to Transaction entities
- Validates data formats (dates, amounts)
- Handles invalid records gracefully
- Implements Spring Batch `ItemProcessor<String[], Transaction>` interface

**Data Validation:**
- Date format: `yyyy-MM-dd`
- Numeric validation for amounts
- Field count validation (8 fields required)
- Field separator: `#` (hash symbol)
- Returns `null` for invalid records (skips them)

### 4. ItemWriter (`TransactionItemWriter`)

**Purpose**: Saves Transaction entities to database
- Batch database operations for performance
- Filters out null items (skipped records)
- Implements Spring Batch `ItemWriter<Transaction>` interface

**Performance Features:**
- Chunk-based processing (configurable chunk size)
- JPA batch operations
- Transaction management per chunk

## Configuration

### Application Properties

```yaml
spring:
  batch:
    job:
      enabled: false  # Disable automatic job execution
    jdbc:
      initialize-schema: never  # Tables already created
  
  datasource:
    hikari:
      transaction-isolation: TRANSACTION_READ_COMMITTED
      maximum-pool-size: 10
      minimum-idle: 2
      
  kafka:
    consumer:
      enable-auto-commit: false
      properties:
        max.poll.interval.ms: 43200000  # 12 hours for long-running jobs
        session.timeout.ms: 300000       # 5 minutes
        heartbeat.interval.ms: 60000     # 1 minute
```

### Job Launcher Configuration

```java
@Bean
public TaskExecutor batchTaskExecutor() {
    ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
    executor.setCorePoolSize(3);  // Match Kafka concurrency
    executor.setMaxPoolSize(10);
    executor.setQueueCapacity(100);
    executor.setThreadNamePrefix("batch-");
    executor.setWaitForTasksToCompleteOnShutdown(true);
    executor.setAwaitTerminationSeconds(30);
    executor.initialize();
    return executor;
}

@Bean
public JobLauncher asyncJobLauncher(JobRepository jobRepository, TaskExecutor batchTaskExecutor) throws Exception {
    TaskExecutorJobLauncher launcher = new TaskExecutorJobLauncher();
    launcher.setJobRepository(jobRepository);
    launcher.setTaskExecutor(batchTaskExecutor);
    launcher.afterPropertiesSet();
    return launcher;
}
```

## Processing Flow

### 1. Message Reception
```java
@KafkaListener(topics = "${kafka.topic.partition}")
public void consumePartition(@Payload PartitionData partitionData, Acknowledgment ack) {
    batchJobService.processPartitionWithBatch(partitionData);
    ack.acknowledge();
}
```

### 2. Job Execution
```java
public void processPartitionWithBatch(PartitionData partitionData) {
    String partitionDataJson = objectMapper.writeValueAsString(partitionData);
    
    // Create unique job identifier to prevent ORA-08177 serialization conflicts
    String uniqueJobId = partitionData.getJobExecutionId() + "-partition-" + partitionData.getPartitionNumber();
    
    JobParameters jobParameters = new JobParametersBuilder()
        .addString("partitionData", partitionDataJson)
        .addString("uniqueJobId", uniqueJobId)
        .addString("partitionNumber", String.valueOf(partitionData.getPartitionNumber()))
        .addString("jobExecutionId", partitionData.getJobExecutionId())
        .addLong("timestamp", System.currentTimeMillis())
        .toJobParameters();
    
    // Synchronized job launch to prevent concurrent INSERT conflicts
    JobExecution jobExecution;
    synchronized (jobLaunchLock) {
        jobExecution = asyncJobLauncher.run(transactionProcessingJob, jobParameters);
        Thread.sleep(50); // Ensure DB transaction completes
    }
}
```

### 3. Step Execution
1. **ItemReader**: Reads CSV records from S3 byte range
2. **ItemProcessor**: Validates and transforms each record
3. **ItemWriter**: Batch saves valid transactions

## Benefits of Spring Batch Integration

### 1. **Enhanced Monitoring**
- Job execution statistics
- Step-level metrics
- Item processing counts
- Error tracking per job

### 2. **Fault Tolerance**
```java
.faultTolerant()
.skipLimit(100)           // Skip up to 100 invalid records
.skip(Exception.class)    // Continue processing on errors
```

### 3. **Job Management**
- Job restart capabilities
- Job parameter tracking
- Execution history
- Status monitoring

### 4. **Performance Optimization**
- Chunk-based processing (configurable size)
- Asynchronous job execution
- Connection pooling
- Batch database operations

### 5. **Metadata Tracking**
Spring Batch automatically creates and manages metadata tables:
- `BATCH_JOB_INSTANCE`
- `BATCH_JOB_EXECUTION`
- `BATCH_JOB_EXECUTION_PARAMS`
- `BATCH_STEP_EXECUTION`
- `BATCH_JOB_EXECUTION_CONTEXT`
- `BATCH_STEP_EXECUTION_CONTEXT`

## Error Handling

### Record-Level Errors
```java
// In TransactionItemProcessor
@Override
public Transaction process(String[] record) throws Exception {
    try {
        // Process record
        return transaction;
    } catch (Exception e) {
        log.warn("Invalid record, skipping: {}", e.getMessage());
        return null; // Skip this record
    }
}
```

### Job-Level Errors
```java
// In BatchJobService
if (jobExecution.getStatus().isUnsuccessful()) {
    throw new RuntimeException("Batch job failed");
}
```

## Monitoring and Observability

### Job Execution Metrics
```java
// Available through Spring Boot Actuator
/actuator/metrics/spring.batch.job
/actuator/metrics/spring.batch.step
```

### Custom Metrics
```java
@Component
public class BatchMetricsCollector {
    private final MeterRegistry meterRegistry;
    
    @EventListener
    public void handleJobExecution(JobExecutionEvent event) {
        Counter.builder("batch.job.executions")
            .tag("job.name", event.getJobExecution().getJobInstance().getJobName())
            .tag("status", event.getJobExecution().getStatus().toString())
            .register(meterRegistry)
            .increment();
    }
}
```

### Database Monitoring
```sql
-- Check recent job executions
SELECT 
    job_instance_id,
    job_name,
    start_time,
    end_time,
    status,
    exit_code
FROM batch_job_execution 
ORDER BY start_time DESC;

-- Check step execution details
SELECT 
    step_name,
    read_count,
    write_count,
    filter_count,
    read_skip_count,
    write_skip_count,
    process_skip_count,
    rollback_count,
    exit_code
FROM batch_step_execution 
WHERE job_execution_id = ?;
```

## Testing

### Integration Test Example
```java
@SpringBootTest
@SpringBatchTest
public class BatchConfigurationIntegrationTest {
    
    @Autowired
    private JobLauncherTestUtils jobLauncherTestUtils;
    
    @Test
    public void testTransactionProcessingJob() throws Exception {
        JobParameters jobParameters = new JobParametersBuilder()
            .addString("partitionData", testPartitionDataJson)
            .toJobParameters();
            
        JobExecution jobExecution = jobLauncherTestUtils.launchJob(jobParameters);
        
        assertEquals(BatchStatus.COMPLETED, jobExecution.getStatus());
    }
}
```

## Migration Notes

### From Direct Processing
1. **Backup**: Ensure database backup before migration
2. **Testing**: Test with small datasets first
3. **Monitoring**: Monitor job execution times vs direct processing
4. **Rollback Plan**: Keep original `TransactionProcessingService` as backup

### Configuration Changes
1. Add Spring Batch dependencies to `pom.xml`
2. Enable batch processing with `@EnableBatchProcessing`
3. Configure batch job launcher
4. Update Kafka consumer to use batch service

## Performance Tuning

### Chunk Size Optimization
```yaml
# Start with 50, adjust based on:
# - Record size
# - Memory constraints  
# - Database performance
chunk.size: 50
```

### Thread Pool Configuration
```java
@Bean
public TaskExecutor batchTaskExecutor() {
    ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
    executor.setCorePoolSize(2);        // Adjust based on CPU cores
    executor.setMaxPoolSize(10);        // Max concurrent jobs
    executor.setQueueCapacity(100);     // Job queue size
    return executor;
}
```

### Database Optimization
```yaml
spring:
  jpa:
    properties:
      hibernate:
        jdbc:
          batch_size: 50              # Match chunk size
        order_inserts: true           # Optimize insert order
        connection:
          provider_disables_autocommit: true
```

This Spring Batch integration provides a robust, scalable, and monitorable solution for processing large transaction datasets while maintaining the distributed processing capabilities of the original design.