# Transaction Batch Worker - Architecture Guide

## System Architecture Overview

### Distributed Processing Architecture

The Transaction Batch Worker is part of a distributed transaction processing system designed to handle large-scale CSV file processing efficiently.

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          DISTRIBUTED TRANSACTION PROCESSING SYSTEM          │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  ┌─────────────────┐    ┌──────────────┐    ┌─────────────────────────────┐ │
│  │   Master App    │    │    Kafka     │    │      Worker Apps           │ │
│  │                 │    │   Message    │    │   (This Application)       │ │
│  │ • File Analysis │───▶│    Queue     │───▶│                            │ │
│  │ • Partitioning  │    │              │    │ • Message Processing       │ │
│  │ • Job Control   │    │ Topics:      │    │ • S3 Download              │ │
│  │                 │    │ - Partitions │    │ • CSV Parsing              │ │
│  └─────────────────┘    │ - Status     │    │ • Database Storage         │ │
│           │              └──────────────┘    └─────────────────────────────┘ │
│           │                                                 │                │
│           ▼                                                 ▼                │
│  ┌─────────────────┐                                ┌─────────────────┐      │
│  │     AWS S3      │◄───────────────────────────────│  Oracle Database│      │
│  │                 │         Byte Range             │                 │      │
│  │ • CSV Files     │         Downloads              │ • Transactions  │      │
│  │ • Large Datasets│                                │ • Audit Trail   │      │
│  └─────────────────┘                                └─────────────────┘      │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Component Interaction Flow

```mermaid
sequenceDiagram
    participant M as Master App
    participant K as Kafka
    participant W as Worker App
    participant S3 as AWS S3
    participant DB as Oracle DB

    M->>S3: Upload CSV file
    M->>M: Analyze file and create partitions
    M->>K: Send PartitionData messages
    K->>W: Deliver partition message
    W->>S3: Download byte range
    S3->>W: Return CSV data chunk
    W->>W: Parse CSV records
    W->>DB: Save transactions (batch)
    W->>K: Acknowledge message
    W->>M: Optional status update
```

## Application Architecture

### Layered Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    PRESENTATION LAYER                       │
│  ┌─────────────────┐  ┌─────────────────┐                  │
│  │ Health Controller│  │ Actuator        │                  │
│  │ /health         │  │ /actuator/*     │                  │
│  └─────────────────┘  └─────────────────┘                  │
├─────────────────────────────────────────────────────────────┤
│                     SERVICE LAYER                          │
│  ┌─────────────────┐  ┌─────────────────┐                  │
│  │Partition        │  │BatchJob         │                  │
│  │Consumer Service │  │Service          │                  │
│  │• Kafka Listener │  │• Job Launcher   │                  │
│  │• Error Handling │  │• Job Parameters │                  │
│  │• Acknowledgment │  │• Job Monitoring │                  │
│  └─────────────────┘  └─────────────────┘                  │
├─────────────────────────────────────────────────────────────┤
│                   BATCH PROCESSING LAYER                   │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────┐ │
│  │S3CsvItemReader  │  │Transaction      │  │Transaction  │ │
│  │• S3 Streaming   │  │ItemProcessor    │  │ItemWriter   │ │
│  │• Byte Range     │  │• Validation     │  │• JDBC Batch │ │
│  │• CSV Parsing    │  │• Transformation │  │• Fast Inserts│ │
│  └─────────────────┘  └─────────────────┘  └─────────────┘ │
├─────────────────────────────────────────────────────────────┤
│                  INTEGRATION LAYER                         │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────┐ │
│  │ Kafka Consumer  │  │   AWS S3        │  │ JdbcTemplate│ │
│  │ Configuration   │  │   Client        │  │• Batch Ops  │ │
│  │• JSON Deserial. │  │• Range Requests │  │• Fast Insert│ │
│  │• Manual Ack     │  │• Region Config  │  │• Transactions│ │
│  └─────────────────┘  └─────────────────┘  └─────────────┘ │
├─────────────────────────────────────────────────────────────┤
│                    DATA LAYER                              │
│  ┌─────────────────┐  ┌─────────────────┐                  │
│  │   Data Models   │  │  Database       │                  │
│  │• PartitionData  │  │• Oracle 21c     │                  │
│  │• Transaction    │  │• Connection Pool│                  │
│  │• POJOs          │  │• Transaction Mgmt│                  │
│  └─────────────────┘  └─────────────────┘                  │
└─────────────────────────────────────────────────────────────┘
```

### Message Processing Pipeline

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│  Kafka      │    │  Partition  │    │  BatchJob   │    │  Spring     │
│  Message    │───▶│  Consumer   │───▶│  Service    │───▶│  Batch Job  │
│  Reception  │    │  Service    │    │             │    │  Execution  │
└─────────────┘    └─────────────┘    └─────────────┘    └─────────────┘
       │                   │                   │                   │
       ▼                   ▼                   ▼                   ▼
 • JSON Parsing      • Error Handling    • Job Params      • Read (S3)
 • Metadata Extract  • Logging          • Job Launch      • Process
 • Header Info       • Acknowledgment   • Monitor Status  • Write (JDBC)

                                                            ┌─────────────┐
                                                            │  Database   │
                                                            │  Storage    │
                                                            │  (Chunks)   │
                                                            └─────────────┘
                                                                   │
                                                                   ▼
                                                            • Batch Insert
                                                            • 200 records/chunk
                                                            • Transaction
```

## Design Patterns

### 1. Message-Driven Architecture

**Pattern**: Event-Driven Consumer
- **Components**: Kafka listeners, message handlers
- **Benefits**: Loose coupling, scalability, fault tolerance
- **Implementation**: `@KafkaListener` with manual acknowledgment

```java
@KafkaListener(topics = "${kafka.topic.partition}", concurrency = "3")
public void consumePartition(@Payload PartitionData data, Acknowledgment ack) {
    try {
        batchJobService.processPartitionWithBatch(data);
        ack.acknowledge(); // Immediate acknowledgment after job launch (Option A)
    } catch (Exception e) {
        // Don't acknowledge - message will be retried
        throw new RuntimeException(e);
    } finally {
        // Ensure acknowledgment happens even on errors for Option A strategy
        if (ack != null) {
            ack.acknowledge();
        }
    }
}
```

### 2. Chunk-Oriented Processing Pattern (Spring Batch)

**Pattern**: Read-Process-Write with Chunking
- **Components**: ItemReader, ItemProcessor, ItemWriter
- **Benefits**: Memory efficient, transactional, fault-tolerant
- **Implementation**: Spring Batch with chunk size of 200

```java
.<String[], Transaction>chunk(200, transactionManager)
    .reader(s3CsvItemReader)
    .processor(transactionItemProcessor)
    .writer(transactionItemWriter)
    .faultTolerant()
    .retryLimit(3)
    .retry(org.springframework.dao.TransientDataAccessException.class)
    .retry(org.springframework.dao.DeadlockLoserDataAccessException.class)
    .retry(org.springframework.dao.CannotAcquireLockException.class)
    .skipLimit(100)
    .skip(Exception.class)
    .noSkip(org.springframework.dao.TransientDataAccessException.class)
```

### 3. Template Method Pattern for Database Access

**Pattern**: JdbcTemplate with BatchPreparedStatementSetter
- **Components**: `TransactionItemWriter` using JdbcTemplate
- **Benefits**: High performance, controlled SQL, no ORM overhead
- **Implementation**: JDBC batch inserts (2-3x faster than JPA)

## Scalability Architecture

### Horizontal Scaling

```
┌─────────────────────────────────────────────────────────────────┐
│                        KAFKA TOPIC                             │
│           (amit-transaction-partitions)                        │
│                                                                │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐      │
│  │Partition │  │Partition │  │Partition │  │Partition │      │
│  │    0     │  │    1     │  │    2     │  │    3     │      │
│  └──────────┘  └──────────┘  └──────────┘  └──────────┘      │
└─────────────────────────────────────────────────────────────────┘
        │             │             │             │
        ▼             ▼             ▼             ▼
┌─────────────┐ ┌─────────────┐ ┌─────────────┐ ┌─────────────┐
│   Worker    │ │   Worker    │ │   Worker    │ │   Worker    │
│ Instance 1  │ │ Instance 2  │ │ Instance 3  │ │ Instance 4  │
│ Port: 8085  │ │ Port: 8086  │ │ Port: 8087  │ │ Port: 8088  │
└─────────────┘ └─────────────┘ └─────────────┘ └─────────────┘
        │             │             │             │
        └─────────────┼─────────────┼─────────────┘
                      ▼
            ┌─────────────────┐
            │  Oracle Database│
            │ (Shared Storage)│
            └─────────────────┘
```

**Scaling Characteristics**:
- **Consumer Group**: All workers join same group (`transaction-workers`)
- **Partition Assignment**: Kafka automatically distributes partitions
- **Database Isolation**: Each worker has separate connection pool
- **No Coordination**: Workers operate independently

### Vertical Scaling

```yaml
# Resource allocation per worker
resources:
  memory: "4Gi"      # JVM heap + overhead
  cpu: "2"           # CPU cores for processing
  connections:
    database: 20     # Max database connections
    kafka: 5         # Kafka consumer connections
```

## Fault Tolerance Design

### Error Handling Strategy

```
┌─────────────────────────────────────────────────────────────────┐
│                    ERROR HANDLING PYRAMID                       │
├─────────────────────────────────────────────────────────────────┤
│                                                                │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │              CRITICAL ERRORS                            │   │
│  │           (Stop Processing)                             │   │
│  │  • Database connection lost                             │   │
│  │  • Kafka broker unavailable                             │   │
│  │  • S3 authentication failure                            │   │
│  └─────────────────────────────────────────────────────────┘   │
│                            ▲                                   │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │                RECOVERABLE ERRORS                       │   │
│  │               (Retry Message)                           │   │
│  │  • S3 temporary unavailability                          │   │
│  │  • Database transaction timeout                         │   │
│  │  • Network connectivity issues                          │   │
│  └─────────────────────────────────────────────────────────┘   │
│                            ▲                                   │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │                 RECORD ERRORS                           │   │
│  │              (Log and Continue)                         │   │
│  │  • Invalid date format                                  │   │
│  │  • Missing CSV fields                                   │   │
│  │  • Invalid numeric values                               │   │
│  └─────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
```

### Circuit Breaker Pattern (Future Enhancement)

```java
// Potential circuit breaker for S3 operations
@CircuitBreaker(name = "s3-download", fallbackMethod = "fallbackDownload")
public List<String[]> downloadAndParseCSV(PartitionData partitionData) {
    // S3 download logic
}

public List<String[]> fallbackDownload(PartitionData partitionData, Exception ex) {
    // Fallback logic or graceful degradation
    log.error("S3 download failed, triggering fallback: {}", ex.getMessage());
    throw new RuntimeException("S3 service unavailable", ex);
}
```

## Data Flow Architecture

### Processing Data Flow

```
┌─────────────┐
│ CSV Record  │ "CUST001,TXN001,TX12345,2024-01-15,100.00,0.00,WITHDRAWAL,1500.00"
└─────────────┘
       │
       ▼ Parse & Validate
┌─────────────┐
│String Array │ ["CUST001", "TXN001", "TX12345", "2024-01-15", "100.00", "0.00", "WITHDRAWAL", "1500.00"]
└─────────────┘
       │
       ▼ Transform
┌─────────────┐
│Transaction  │ Transaction(transactionId="TX12345", customerId="CUST001", ...)
│   Entity    │
└─────────────┘
       │
       ▼ Batch Collect
┌─────────────┐
│List<Trans>  │ [Transaction1, Transaction2, ..., TransactionN]
└─────────────┘
       │
       ▼ Database Save
┌─────────────┐
│ Persisted   │ Records saved to TRANSACTION table
│ Records     │
└─────────────┘
```

### Byte Range Processing

```
┌─────────────────────────────────────────────────────────────────┐
│                     S3 OBJECT (10GB CSV)                       │
├─────────────────────────────────────────────────────────────────┤
│                                                                │
│  Bytes: 0-2MB      │  Bytes: 2-4MB    │  Bytes: 4-6MB      │  │
│  ┌─────────────┐   │  ┌─────────────┐ │  ┌─────────────┐   │  │
│  │ Partition 1 │   │  │ Partition 2 │ │  │ Partition 3 │   │  │
│  │   Worker A  │   │  │   Worker B  │ │  │   Worker C  │   │  │
│  └─────────────┘   │  └─────────────┘ │  └─────────────┘   │  │
│                                                                │
│  ┌─────────────┐   │  ┌─────────────┐ │  ┌─────────────┐   │  │
│  │ Partition 4 │   │  │ Partition 5 │ │  │ Partition 6 │   │  │
│  │   Worker D  │   │  │   Worker A  │ │  │   Worker B  │   │  │
│  └─────────────┘   │  └─────────────┘ │  └─────────────┘   │  │
│  Bytes: 6-8MB      │  Bytes: 8-10MB   │  Bytes: 10GB End   │  │
└─────────────────────────────────────────────────────────────────┘
```

## Security Architecture

### Authentication Flow

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│  Worker     │    │     AWS     │    │     S3      │
│Application  │    │   IAM/STS   │    │   Bucket    │
└─────────────┘    └─────────────┘    └─────────────┘
       │                   │                   │
       │ 1. Assume Role    │                   │
       │──────────────────▶│                   │
       │                   │                   │
       │ 2. Temp Creds     │                   │
       │◄──────────────────│                   │
       │                   │                   │
       │ 3. S3 Request (with temp creds)       │
       │──────────────────────────────────────▶│
       │                   │                   │
       │ 4. CSV Data       │                   │
       │◄──────────────────────────────────────│
```

### Data Security

1. **In Transit**: HTTPS for S3, SSL for Kafka and database
2. **At Rest**: S3 server-side encryption, Oracle transparent data encryption
3. **Application**: No sensitive data in logs, secure configuration management

## Performance Architecture

### Optimization Strategies

#### Database Optimization
```yaml
# Spring Batch chunk processing
spring:
  batch:
    chunk-size: 200                   # Records per commit
    
# HikariCP connection pool
datasource:
  hikari:
    maximum-pool-size: 10             # Max connections
    minimum-idle: 2                   # Min idle connections
    connection-timeout: 30000         # 30 seconds
    auto-commit: false                # Manual transaction management
```

#### JdbcTemplate Batch Processing
```java
// High-performance batch inserts using JdbcTemplate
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

#### Memory Optimization
```java
// Spring Batch streaming - processes in chunks, not all at once
// ItemReader reads one record at a time
// Chunks of 200 records are processed and committed
// Memory footprint: ~200 records maximum in memory
```

This architecture ensures the Transaction Batch Worker can scale horizontally, handle failures gracefully, and process large volumes of transaction data efficiently while maintaining data consistency and security.