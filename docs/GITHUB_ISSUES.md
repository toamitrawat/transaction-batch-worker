# Code Review: GitHub Issues

28 issues identified across 5 categories. Create the following 6 GitHub issues on `toamitrawat/transaction-batch-worker`.

---

## Issue 1: [CRITICAL] Security: Hardcoded credentials and sensitive data in logs

**Labels:** `security`, `critical`

### Description

The codebase has several security vulnerabilities that should be addressed immediately before any production deployment.

### Findings

#### 1A. Hardcoded database credentials in source control

**Files:** `src/main/resources/application.yml` (lines 6-8), `README.md` (lines 67-69)

The database username (`amit`) and password (`Welcome123`) are committed directly in `application.yml`:

```yaml
datasource:
  url: jdbc:oracle:thin:@localhost:1521/XEPDB1
  username: amit
  password: Welcome123
```

The same credentials also appear in the `README.md` configuration example.

**Recommended fix:**
- Replace with environment variable placeholders:
  ```yaml
  datasource:
    url: ${DB_URL:jdbc:oracle:thin:@localhost:1521/XEPDB1}
    username: ${DB_USERNAME}
    password: ${DB_PASSWORD}
  ```
- `DB_USERNAME` and `DB_PASSWORD` should have no defaults so the app fails to start if they are unset.
- Also externalize: Kafka bootstrap servers (line 20), topic (line 41), consumer group (line 43), and AWS region (line 37).
- Remove credentials from `README.md` and document required environment variables instead.

#### 1B. Sensitive financial data logged by skip listener

**File:** `src/main/java/.../batch/TransactionSkipListener.java` (lines 20-43)

The skip listener logs full CSV records including customer IDs, transaction amounts, and balances:

```java
// Line 22: Logs entire raw record
log.error("Skipped record during PROCESS phase. Record: {} | Error: {}",
        Arrays.toString(item), t.getMessage(), t);

// Lines 26-29: Logs customer ID explicitly
log.error("Skipped record details - Customer ID: {}, Transaction ID: {}, Fields count: {}",
        item[0], item[2], item.length);

// Line 42: Dumps full Transaction object (customer ID, balances, amounts)
log.error("Failed transaction details: {}", item);
```

**Recommended fix:**
- Remove `Arrays.toString(item)` from line 22. Log only field count.
- Remove customer ID from line 26. Keep only transaction ID and field count.
- Remove the full object dump on line 42 entirely.

#### 1C. Hibernate SQL parameter logging at TRACE level

**File:** `src/main/resources/logback-spring.xml` (lines 98-104)

```xml
<logger name="org.hibernate.SQL" level="DEBUG" additivity="false">
<logger name="org.hibernate.type.descriptor.sql.BasicBinder" level="TRACE" additivity="false">
```

At TRACE level, Hibernate logs every bound parameter value — including customer IDs, financial amounts, and balances — to the application log file.

**File:** `src/main/resources/application.yml` (line 55)

```yaml
com.transaction.batch.worker: DEBUG
```

Application logging is set to DEBUG for production.

**Recommended fix:**
- Change Hibernate loggers to `level="WARN"`.
- Change application logger (logback line 74) from `DEBUG` to `INFO`.
- Change `application.yml` line 55 from `DEBUG` to `INFO`.
- Create `application-dev.yml` with DEBUG/TRACE settings for local development.
- Create `application-prod.yml` with INFO/WARN settings for production.

### Acceptance Criteria

- [ ] No credentials in any tracked file (`git grep -i "Welcome123"` returns nothing)
- [ ] App fails to start without `DB_USERNAME`/`DB_PASSWORD` environment variables
- [ ] Process a batch with skip errors; grep logs for customer IDs and balances — confirm absent
- [ ] Hibernate SQL parameter values no longer in logs at INFO level
- [ ] Environment-specific profiles exist for dev and prod

---

## Issue 2: [HIGH] Data correctness: Silent zero-defaults, global error count, broken queries

**Labels:** `bug`, `high-priority`

### Description

Multiple issues cause incorrect data in production: invalid financial amounts silently become $0.00, job statistics count errors from ALL jobs globally, and the failed-jobs API endpoint always returns empty.

### Findings

#### 2A. Invalid financial amounts silently default to zero

**File:** `src/main/java/.../batch/TransactionItemProcessor.java` (lines 55-65)

```java
private BigDecimal parseBigDecimal(String value, String fieldName) {
    try {
        String cleanValue = value.trim();
        if (cleanValue.isEmpty()) {
            return BigDecimal.ZERO;
        }
        return new BigDecimal(cleanValue);
    } catch (NumberFormatException e) {
        log.warn("Invalid {} amount, defaulting to zero: {}", fieldName, value);
        return BigDecimal.ZERO;  // <-- "abc" becomes $0.00 silently
    }
}
```

In a financial system, a value like `"abc"` for a withdrawal amount should cause the record to be rejected, not inserted with `$0.00`.

**Recommended fix:**
- Add a `boolean allowEmptyAsZero` parameter to `parseBigDecimal`:
  - Empty string + `allowEmptyAsZero=true` -> `BigDecimal.ZERO` (for withdrawal/deposit — legitimate when only one type applies)
  - Empty string + `allowEmptyAsZero=false` -> throw `IllegalArgumentException` (for balance — always required)
  - Non-empty non-numeric -> always throw `IllegalArgumentException` (record gets skipped by batch framework)
- Call sites: `parseBigDecimal(record[4], "withdrawal_amount", true)`, `parseBigDecimal(record[5], "deposit_amount", true)`, `parseBigDecimal(record[7], "balance", false)`

#### 2B. Oracle error count queries ALL jobs globally

**File:** `src/main/java/.../batch/BatchJobStatsListener.java` (lines 108-119)

```java
private long getOracleErrorCount(Long jobExecutionId) {
    // Note: jobExecutionId parameter is received but NEVER USED
    String query = "SELECT COUNT(*) FROM ERR$_TRANSACTION";  // <-- no WHERE clause
    Long count = jdbcTemplate.queryForObject(query, Long.class);
    return count != null ? count : 0L;
}
```

This counts ALL errors ever recorded in the Oracle DML error logging table, not just errors from the current job. Multiple concurrent jobs all see inflated counts. As the table grows, the query will slow down.

**Recommended fix:**
1. In `TransactionItemWriter.java` (line 27): Use the Oracle `LOG ERRORS` tag feature to tag errors per job. Change `LOG ERRORS INTO ERR$_TRANSACTION REJECT LIMIT UNLIMITED` to `LOG ERRORS INTO ERR$_TRANSACTION ('job-<uniqueJobId>') REJECT LIMIT UNLIMITED`.
2. Make `TransactionItemWriter` `@StepScope` and inject the job tag via `@Value("#{jobParameters['uniqueJobId']}")`.
3. In `BatchJobStatsListener.getOracleErrorCount`: Change query to `SELECT COUNT(*) FROM ERR$_TRANSACTION WHERE ORA_ERR_TAG$ = ?` and pass the job tag.

**Files to modify:**
- `TransactionItemWriter.java` — accept job tag, build SQL dynamically
- `BatchConfiguration.java` — make writer `@StepScope`, inject job parameter
- `BatchJobStatsListener.java` — filter query by tag

#### 2C. Null safety crash in BatchJobStatsListener

**File:** `src/main/java/.../batch/BatchJobStatsListener.java` (line 49)

```java
StepExecution stepExecution = jobExecution.getStepExecutions().iterator().next();
```

If the job fails before any step executes (e.g., during parameter validation), `getStepExecutions()` returns an empty collection, and `iterator().next()` throws `NoSuchElementException`.

**Recommended fix:**
```java
Collection<StepExecution> stepExecutions = jobExecution.getStepExecutions();
if (stepExecutions.isEmpty()) {
    log.warn("No step executions found for job {}, recording stats with zero counts", jobExecution.getId());
    // Build stats with all counts as 0, still save the record
} else {
    StepExecution stepExecution = stepExecutions.iterator().next();
    // ... existing metric extraction
}
```

#### 2D. getFailedJobs() always returns empty list

**File:** `src/main/java/.../service/BatchJobManagementService.java` (line 76)

```java
List<Map<String, Object>> failedJobs = jobExplorer.findRunningJobExecutions("transactionProcessingJob")
    .stream()
    .filter(je -> je.getStatus().isUnsuccessful())  // <-- RUNNING jobs filtered for UNSUCCESSFUL = always empty
```

`findRunningJobExecutions()` returns only executions with status STARTED/STARTING. Filtering those for `isUnsuccessful()` will always produce an empty list.

**Recommended fix:**
```java
List<JobInstance> instances = jobExplorer.getJobInstances("transactionProcessingJob", 0, 100);
List<Map<String, Object>> failedJobs = instances.stream()
    .flatMap(instance -> jobExplorer.getJobExecutions(instance).stream())
    .filter(je -> je.getStatus().isUnsuccessful())
    .map(je -> Map.of(/* ... existing mapping ... */))
    .collect(Collectors.toList());
```

### Acceptance Criteria

- [ ] CSV record with `balance="abc"` is skipped, not inserted with balance=0
- [ ] CSV record with empty withdrawal amount is still inserted with withdrawal=0
- [ ] Two concurrent jobs each report only their own error count in `BATCH_JOB_STATS`
- [ ] Job failure before step execution does not throw `NoSuchElementException`; stats saved with zero counts
- [ ] `GET /api/jobs/failed` returns actual failed jobs after a job failure

---

## Issue 3: [HIGH] Resilience: Silent data loss, resource leaks, race conditions

**Labels:** `bug`, `high-priority`

### Description

The application silently loses data when Kafka message processing fails, leaks S3 streams on errors, and uses a fragile `Thread.sleep` for synchronization.

### Findings

#### 3A. Kafka messages always acknowledged even on failure — silent data loss

**File:** `src/main/java/.../service/PartitionConsumerService.java` (lines 55-60)

```java
} finally {
    // Always acknowledge to prevent blocking the consumer
    // Bad records are in Oracle error table
    // Failed jobs can be manually investigated and restarted if needed
    acknowledgment.acknowledge();
    log.info("Acknowledged Kafka message for partition {}", partitionData.getPartitionNumber());
}
```

The `finally` block always acknowledges, even when the catch block fires due to infrastructure failures (S3 unreachable, DB connection pool exhausted, OOM). Failed messages are never retried — this is silent data loss.

**Recommended fix:**
- Move `acknowledgment.acknowledge()` to the end of the `try` block (after success on line 40).
- Remove the `finally` block entirely.
- In the `catch` block, re-throw the exception to let Kafka's error handler manage retries:
  ```java
  } catch (Exception e) {
      log.error("Failed to process partition {}: {}", partitionData.getPartitionNumber(), e.getMessage(), e);
      throw e;  // Let Kafka error handler retry or send to DLT
  }
  ```
- Configure `DefaultErrorHandler` in `KafkaConsumerConfig` with retry policy:
  ```java
  DefaultErrorHandler errorHandler = new DefaultErrorHandler(new FixedBackOff(5000L, 3L));
  factory.setCommonErrorHandler(errorHandler);
  ```

#### 3B. S3 stream resource leak on failure

**File:** `src/main/java/.../batch/S3CsvItemReader.java` (lines 91-123)

Two leak scenarios:
1. If an exception occurs after `s3Client.getObject()` (line 110) but before `initializeReader()` completes, the S3 stream is leaked — no try-catch-finally wraps the initialization.
2. If the batch step fails mid-read (exception during processing/writing), `closeResources()` is never called. It is only called when `read()` returns `null` at end-of-stream (line 84-86).

**Recommended fix:**
1. Wrap `initializeReader()` body in try-catch that calls `closeResources()` on failure:
   ```java
   try {
       s3InputStream = s3Client.getObject(getObjectRequest);
       // ... rest of initialization
   } catch (Exception e) {
       closeResources();
       throw e;
   }
   ```
2. Implement `ItemStream` interface so Spring Batch calls `close()` on step completion/failure:
   ```java
   public class S3CsvItemReader implements ItemReader<String[]>, ItemStream {
       @Override
       public void close() { closeResources(); }
       @Override
       public void open(ExecutionContext ctx) { /* no-op */ }
       @Override
       public void update(ExecutionContext ctx) { /* no-op */ }
   }
   ```

#### 3C. S3Client bean never closed on shutdown

**File:** `src/main/java/.../config/AwsConfig.java` (line 16)

```java
@Bean
public S3Client s3Client() {
    return S3Client.builder()
        .region(Region.of(region))
        .credentialsProvider(DefaultCredentialsProvider.create())
        .build();
}
```

`S3Client` implements `SdkAutoCloseable` but the bean has no destroy method configured.

**Recommended fix:**
```java
@Bean(destroyMethod = "close")
public S3Client s3Client() { ... }
```

#### 3D. Fragile Thread.sleep synchronization

**File:** `src/main/java/.../service/BatchJobService.java` (lines 51-55)

```java
synchronized (jobLaunchLock) {
    jobExecution = asyncJobLauncher.run(transactionProcessingJob, jobParameters);
    Thread.sleep(50);  // <-- Unreliable; the actual fix is ISOLATION_READ_COMMITTED in BatchConfiguration
}
```

The `ISOLATION_READ_COMMITTED` setting in `BatchConfiguration.java` (line 51) already prevents ORA-08177. The `Thread.sleep(50)` is redundant and fragile.

**Recommended fix:** Remove `Thread.sleep(50)`. Keep the `synchronized` block as a safety measure.

### Acceptance Criteria

- [ ] Kill Oracle mid-processing — Kafka message is NOT acknowledged and redelivered on consumer restart
- [ ] S3 access failure (invalid bucket) — no leaked file descriptors (verify with `lsof` or JMX)
- [ ] Graceful app shutdown — S3Client `close()` is called
- [ ] Concurrent batch jobs — no `InterruptedException` or ORA-08177 errors after sleep removal

---

## Issue 4: [MEDIUM] Performance: Hardcoded tuning parameters, duplicate objects

**Labels:** `enhancement`, `performance`

### Description

Several performance-related configurations are hardcoded and should be externalized for tuning without code changes.

### Findings

#### 4A. MAX_POLL_RECORDS hardcoded to 1

**File:** `src/main/java/.../config/KafkaConsumerConfig.java` (line 46)

```java
configProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);
```

Each Kafka message contains only partition metadata (not actual data), so polling more than 1 at a time is safe. With concurrency=3, polling 3 at a time would be more efficient.

**Recommended fix:**
```java
@Value("${kafka.consumer.max-poll-records:3}")
private int maxPollRecords;
// ...
configProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, maxPollRecords);
```

#### 4B. Chunk size hardcoded to 200

**File:** `src/main/java/.../config/BatchConfiguration.java` (line 69)

```java
.<String[], Transaction>chunk(200, transactionManager)
```

Also hardcoded in `BatchJobStatsListener.java` (line 91): `.chunkSize(200)`.

**Recommended fix:**
```java
@Value("${batch.chunk-size:200}")
private int chunkSize;
// Use: .chunk(chunkSize, transactionManager)
```
Inject the same property in `BatchJobStatsListener` as well.

#### 4C. Three separate ObjectMapper instances

**Files:**
- `src/main/java/.../batch/S3CsvItemReader.java` (line 37): `private final ObjectMapper objectMapper = new ObjectMapper();`
- `src/main/java/.../batch/BatchJobStatsListener.java` (line 26): `private final ObjectMapper objectMapper = new ObjectMapper();`
- `src/main/java/.../service/BatchJobService.java` (line 22): `private final ObjectMapper objectMapper = new ObjectMapper();`

Spring Boot auto-configures a shared `ObjectMapper` bean. Creating separate instances wastes memory and misses any Jackson configuration applied to the shared bean.

**Recommended fix:** Inject the Spring-managed `ObjectMapper` bean in all three classes. For `@RequiredArgsConstructor` classes: remove `= new ObjectMapper()` and keep `private final ObjectMapper objectMapper;` so Lombok includes it in the constructor.

#### 4D. Thread pool sizing hardcoded

**File:** `src/main/java/.../config/BatchJobLauncherConfig.java` (lines 17-19)

```java
executor.setCorePoolSize(3);
executor.setMaxPoolSize(10);
executor.setQueueCapacity(100);
```

**Recommended fix:** Extract to `@Value` properties:
```java
@Value("${batch.thread-pool.core-size:3}") private int corePoolSize;
@Value("${batch.thread-pool.max-size:10}") private int maxPoolSize;
@Value("${batch.thread-pool.queue-capacity:100}") private int queueCapacity;
```

### Acceptance Criteria

- [ ] All tuning parameters configurable via `application.yml` or environment variables
- [ ] Only one `ObjectMapper` instance in the Spring context
- [ ] Override `batch.chunk-size=500` at startup — verify via `BATCH_JOB_STATS.CHUNK_SIZE`

---

## Issue 5: [LOWER] Code quality: Broken tests, wrong HTTP codes, fake health endpoint

**Labels:** `enhancement`, `testing`

### Description

Unit tests are broken, REST endpoints return incorrect HTTP status codes, and the health endpoint provides no actual health information.

### Findings

#### 5A. REST endpoints return HTTP 200 for not-found responses

**File:** `src/main/java/.../controller/BatchJobStatsController.java` (lines 33-37, 58-62)

```java
if (stats == null) {
    return ResponseEntity.ok(Map.of(      // <-- HTTP 200 OK
        "success", false,                  // <-- but body says "false"
        "message", "Stats not found..."
    ));
}
```

**Recommended fix:** Use `ResponseEntity.status(HttpStatus.NOT_FOUND).body(...)` for not-found responses.

#### 5B. Duplicate header skip logic

**File:** `src/main/java/.../batch/S3CsvItemReader.java` (lines 74, 77)

```java
if (csvProperties.isSkipHeader() && !headerSkipped) {
    String[] firstRecord = csvReader.readNext();
    if (firstRecord != null && isHeaderRow(firstRecord)) {
        log.debug("Skipped header row...");
    } else {
        headerSkipped = true;     // <-- set on line 74
        return firstRecord;
    }
    headerSkipped = true;         // <-- set again on line 77
}
```

**Recommended fix:** Set `headerSkipped = true` once at the beginning of the `if` block, before reading.

#### 5C. Redundant @Configuration on CsvProperties

**File:** `src/main/java/.../config/CsvProperties.java` (line 7)

`@Configuration` is not needed on a `@ConfigurationProperties` class.

**Recommended fix:** Remove `@Configuration`. Add `@ConfigurationPropertiesScan` on `WorkerApplication.java`.

#### 5D. ALL unit tests are broken (NPE)

**File:** `src/test/java/.../batch/TransactionItemProcessorTest.java`

Every test creates the processor with `new TransactionItemProcessor()` (line 18), but the processor's `csvProperties` field is `@Autowired` (line 19-20 in processor). Since no Spring context is loaded, `csvProperties` is `null`. Line 24 in the processor (`csvProperties.getExpectedFieldCount()`) throws `NullPointerException` for EVERY test.

Additionally:
- `testProcessIncompleteRecord` (line 88) asserts `null` return, but the actual code throws `IllegalArgumentException`
- `testProcessInvalidDate` (line 103) asserts `null` return, but the actual code throws `IllegalArgumentException`

**Recommended fix:**
- Use `@SpringBootTest` or manually inject/mock `CsvProperties`
- Fix assertions: incomplete records and invalid dates throw exceptions, not return null

#### 5E. Health endpoint is fake

**File:** `src/main/java/.../controller/HealthController.java` (lines 14-21)

```java
@GetMapping("/health")
public Map<String, Object> health() {
    return Map.of(
        "status", "UP",  // <-- Always "UP", even if DB/Kafka/S3 are down
        "timestamp", LocalDateTime.now(),
        "service", "transaction-batch-worker"
    );
}
```

The README (line 134) references `/actuator/health` which doesn't exist — no `spring-boot-starter-actuator` dependency.

**Recommended fix:** Either:
- Add `spring-boot-starter-actuator` to `pom.xml` and use Spring Boot's built-in health infrastructure
- Or inject `JdbcTemplate`/`S3Client` into the controller and perform actual connectivity checks

#### 5F. Extremely low test coverage

Only 4 test files exist for 20+ source classes. Missing tests for all critical components:
- `PartitionConsumerService` (Kafka acknowledgment behavior)
- `BatchJobService` (job launch, synchronization)
- `S3CsvItemReader` (streaming, resource cleanup, header skip)
- `TransactionItemWriter` (batch insert SQL)
- `BatchJobStatsListener` (null step execution, error count)
- `BatchJobManagementService` (failed jobs query)
- All REST controllers
- `BatchConfigurationIntegrationTest` (lines 40-45) acknowledges it will fail: `// Note: This test will fail on S3 access in CI/CD`

**Recommended fix (priority order):**
1. Fix existing broken tests first
2. `PartitionConsumerServiceTest` — verify acknowledgment behavior
3. `S3CsvItemReaderTest` — resource cleanup, header skip (mock S3Client)
4. `TransactionItemWriterTest` — batch insert SQL with job tag
5. `BatchJobManagementServiceTest` — verify failed jobs query
6. Controller tests using `@WebMvcTest` and `MockMvc`

### Acceptance Criteria

- [ ] `GET /api/stats/999999` returns HTTP 404 (not 200 with `success: false`)
- [ ] `GET /api/health` returns actual DOWN status when DB is unavailable
- [ ] `mvn test` — all tests pass
- [ ] Test coverage >60% on non-config classes

---

## Issue 6: Code Review Tracking Issue

**Labels:** `tracking`

### Description

This is a tracking issue for the code review performed on the transaction-batch-worker codebase. 28 issues were identified across 5 categories.

### Summary

| Phase | Category | Issues | Severity | Effort |
|-------|----------|--------|----------|--------|
| 1 | Security | 1A, 1B, 1C | Critical | ~1 day |
| 2 | Data Correctness | 2A, 2B, 2C, 2D | High | ~1-2 days |
| 3 | Resilience | 3A, 3B, 3C, 3D | High | ~2-3 days |
| 4 | Performance | 4A, 4B, 4C, 4D | Medium | ~1 day |
| 5 | Code Quality & Testing | 5A, 5B, 5C, 5D, 5E, 5F | Lower | ~3-5 days |

### Related Issues

- [ ] #1 — [CRITICAL] Security: Hardcoded credentials and sensitive data in logs
- [ ] #2 — [HIGH] Data correctness: Silent zero-defaults, global error count, broken queries
- [ ] #3 — [HIGH] Resilience: Silent data loss, resource leaks, race conditions
- [ ] #4 — [MEDIUM] Performance: Hardcoded tuning parameters, duplicate objects
- [ ] #5 — [LOWER] Code quality: Broken tests, wrong HTTP codes, fake health endpoint

### Implementation Order

1. **Phase 1 (Security)** — Deploy same day. Highest risk if credentials are exposed.
2. **Phase 2 (Data Correctness)** — Deploy within 1-2 days. Financial data integrity at stake.
3. **Phase 3 (Resilience)** — Deploy within 3-5 days. Prevents silent data loss.
4. **Phase 4 (Performance)** — Deploy within 1-2 weeks. Quick wins for operational flexibility.
5. **Phase 5 (Code Quality)** — Deploy within 2-3 weeks. Foundation for maintainability.

### Files Affected (Complete List)

| File | Phases |
|------|--------|
| `src/main/resources/application.yml` | 1A, 1B |
| `README.md` | 1A |
| `src/main/resources/application-dev.yml` (new) | 1C |
| `src/main/resources/application-prod.yml` (new) | 1C |
| `src/main/java/.../batch/TransactionSkipListener.java` | 1B |
| `src/main/resources/logback-spring.xml` | 1B |
| `src/main/java/.../batch/TransactionItemProcessor.java` | 2A |
| `src/main/java/.../batch/BatchJobStatsListener.java` | 2B, 2C, 4B, 4C |
| `src/main/java/.../batch/TransactionItemWriter.java` | 2B |
| `src/main/java/.../config/BatchConfiguration.java` | 2B, 4B |
| `src/main/java/.../service/BatchJobManagementService.java` | 2D |
| `src/main/java/.../service/PartitionConsumerService.java` | 3A |
| `src/main/java/.../config/KafkaConsumerConfig.java` | 3A, 4A |
| `src/main/java/.../batch/S3CsvItemReader.java` | 3B, 4C, 5B |
| `src/main/java/.../config/AwsConfig.java` | 3C |
| `src/main/java/.../service/BatchJobService.java` | 3D, 4C |
| `src/main/java/.../config/BatchJobLauncherConfig.java` | 4D |
| `src/main/java/.../controller/BatchJobStatsController.java` | 5A |
| `src/main/java/.../config/CsvProperties.java` | 5C |
| `src/main/java/.../WorkerApplication.java` | 5C |
| `src/main/java/.../controller/HealthController.java` | 5E |
| `src/test/java/.../batch/TransactionItemProcessorTest.java` | 5D |
| New test files (4+) | 5F |
