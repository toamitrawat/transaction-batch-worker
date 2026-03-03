# Transaction Batch Worker

A Spring Boot worker application that processes large CSV transaction files in a distributed manner using **Spring Batch framework**. It consumes partition metadata from Kafka and processes specific byte ranges from S3, enabling parallel processing of massive datasets with reliable delivery guarantees.

## Quick Start

```bash
# Build the project
mvn clean package

# Run the application
java -jar target/transaction-batch-worker-1.0.0.jar
```

## Complete Documentation

### Core Documentation
- **[Project Overview](docs/PROJECT_OVERVIEW.md)** - System architecture and use cases
- **[Setup Guide](docs/SETUP_GUIDE.md)** - Complete installation instructions
- **[API Documentation](docs/API_DOCUMENTATION.md)** - Technical implementation details
- **[Architecture Guide](docs/ARCHITECTURE.md)** - Design patterns and scalability
- **[Spring Batch Integration](docs/SPRING_BATCH_INTEGRATION.md)** - Spring Batch framework guide

### Operations Documentation
- **[Monitoring Guide](docs/MONITORING.md)** - Metrics, logging, and dashboards
- **[Troubleshooting Guide](docs/TROUBLESHOOTING.md)** - Common issues and solutions

## Key Features

- **Spring Batch Framework**: Enterprise-grade batch processing with job management
- **Distributed Processing**: Multiple workers process different file portions simultaneously
- **Byte-Range Downloads**: Downloads only required data chunks from S3
- **Reliable Messaging**: Kafka ACK fires only after confirmed batch job COMPLETED status
- **Dead Letter Topic (DLT)**: Permanently failing messages routed to DLT after 3 retries — no infinite loops
- **Batch Operations**: Optimized JDBC bulk inserts with Oracle `LOG ERRORS` DML error logging
- **Fault Tolerance**: Spring Batch retry/skip, DLT routing, and comprehensive error logging
- **Job Monitoring**: Built-in job execution tracking via `BATCH_JOB_STATS` table and REST API; `GET /api/jobs/running` for live in-progress visibility

## System Architecture

```
Master App → Kafka Topic (amit-transaction-partitions)
                  ↓
          PartitionConsumerService  (3 concurrent consumers)
                  ↓
          BatchJobService           (syncJobLauncher — blocks until COMPLETED)
                  ↓
          Spring Batch Job
          ├── S3CsvItemReader       (byte-range stream from S3)
          ├── TransactionItemProcessor (validate & transform CSV → Transaction)
          └── TransactionItemWriter  (JDBC batch INSERT with LOG ERRORS)
                  ↓
          Kafka ACK (on COMPLETED) or rethrow → DefaultErrorHandler → DLT
```

## Technology Stack

| Component | Technology | Purpose |
|-----------|------------|---------|
| **Framework** | Spring Boot 3.4.11 | Application foundation |
| **Batch Processing** | Spring Batch 5.2.4 | Job management and execution |
| **Runtime** | Java 21 | Execution environment |
| **Messaging** | Apache Kafka (3 concurrent consumers) | Distributed message queue |
| **Database** | Oracle 21c XE | Transaction storage |
| **Storage** | AWS S3 | CSV file repository |
| **Build** | Maven | Dependency management |

## Configuration Example

```yaml
spring:
  datasource:
    url: jdbc:oracle:thin:@localhost:1521/XEPDB1
    username: <db-user>          # use env vars or secrets manager in production
    password: <db-password>
    hikari:
      transaction-isolation: TRANSACTION_READ_COMMITTED
      maximum-pool-size: 10

  kafka:
    bootstrap-servers: localhost:29092
    consumer:
      enable-auto-commit: false

aws:
  region: ap-south-1

kafka:
  topic:
    partition: amit-transaction-partitions
  consumer:
    group-id: transaction-workers-1
    retry-attempts: 3        # retries before routing to DLT
    retry-backoff-ms: 5000   # ms between retries

csv:
  delimiter: "#"           # Configurable: "#", ",", "|", "\t", etc.
  skip-header: true
  expected-field-count: 8

server:
  port: 8085
```

## Processing Flow

1. **Receive Message**: Kafka delivers `PartitionData` to one of 3 concurrent listeners
2. **Launch Batch Job**: `syncJobLauncher` runs the Spring Batch job **synchronously** on the listener thread
3. **Download Data**: `S3CsvItemReader` fetches the specific byte range from S3
4. **Parse CSV**: `TransactionItemProcessor` validates and converts CSV rows to `Transaction` objects
5. **Save Data**: `TransactionItemWriter` performs JDBC batch INSERT with Oracle `LOG ERRORS`
6. **Acknowledge**: Kafka offset ACKed **only after** job exits with `COMPLETED` status
7. **On failure**: Exception rethrown → `DefaultErrorHandler` retries up to 3 times → routes to DLT

## Running the Application

### Development
```bash
mvn spring-boot:run
```

### Production
```bash
mvn clean package
java -jar target/transaction-batch-worker-1.0.0.jar
```

### Multiple Workers (Horizontal Scaling)
```bash
# Terminal 1
java -jar target/transaction-batch-worker-1.0.0.jar --server.port=8085

# Terminal 2
java -jar target/transaction-batch-worker-1.0.0.jar --server.port=8086

# Terminal 3
java -jar target/transaction-batch-worker-1.0.0.jar --server.port=8087
```

All instances join the same consumer group (`transaction-workers-1`) and Kafka distributes partitions automatically.

## Monitoring

Custom REST endpoints (no Spring Boot Actuator dependency):

| Endpoint | Purpose |
|----------|---------|
| `GET /api/health` | Health check |
| `GET /api/info` | Application info |
| `GET /api/stats` | All job statistics |
| `GET /api/stats/{jobExecutionId}` | Stats for a specific job |
| `GET /api/stats/file/{fileName}` | Aggregated stats per file (incl. `runningPartitions`, `IN_PROGRESS` status) |
| `GET /api/jobs/running` | Count + details of currently running jobs |
| `GET /api/jobs/failed` | List failed jobs |
| `POST /api/jobs/restart/{jobExecutionId}` | Restart a failed job |

See the [Monitoring Guide](docs/MONITORING.md) for complete details.

## Error Handling

| Failure Scenario | Behavior |
|---|---|
| Invalid CSV record | Spring Batch skip (up to 100 per job); logged via `TransactionSkipListener` |
| Transient DB error | Spring Batch retry (up to 3 times within the job step) |
| Constraint violation | Routed to Oracle `ERR$_TRANSACTION` error table via `LOG ERRORS` |
| Job exits FAILED/STOPPED | Exception rethrown; `DefaultErrorHandler` retries the Kafka message |
| Permanently failing message | After 3 retries → published to `amit-transaction-partitions.DLT`; DEAD LETTER logged |
| Already-completed redelivery | Detected by SHA-256 idempotency key; ACKed without reprocessing |

## CSV Format

Default format with `#` delimiter:
```csv
customerId#trans_num#transaction_id#transaction_date#withdrawal_amount#deposit_amount#transaction_type#balance
673440#245894#MGEIQ3RW9Q#2021-12-23#4459.12#3011.44#CREDIT#70945.54
401004#747963#Q2M88DH64S#2022-11-11#8775.47#1224.05#DEBIT#41002.02
```

Change the delimiter via `csv.delimiter` property — comma, pipe, and tab are also supported.

## Database Schema

```sql
CREATE TABLE TRANSACTION (
    TRANSACTION_ID   VARCHAR2(255) PRIMARY KEY,
    CUSTOMER_ID      VARCHAR2(255),
    TRANS_NUM        VARCHAR2(255),
    TRANSACTION_DATE DATE,
    WITHDRAWAL_AMOUNT NUMBER(15,2),
    DEPOSIT_AMOUNT   NUMBER(15,2),
    TRANSACTION_TYPE VARCHAR2(255),
    BALANCE          NUMBER(15,2)
);

-- Oracle DML error logging table (auto-created by DBMS_ERRLOG)
-- EXEC DBMS_ERRLOG.CREATE_ERROR_LOG('TRANSACTION', 'ERR$_TRANSACTION');
```

## Contributing

1. Follow the existing code style and patterns (Lombok, SLF4J, Spring Batch conventions)
2. Add tests for new functionality
3. Update documentation for any changes
4. Ensure `mvn test -Dtest=TransactionItemProcessorTest` passes before submitting

---

**For detailed information, refer to the comprehensive documentation in the [docs](docs/) directory.**
