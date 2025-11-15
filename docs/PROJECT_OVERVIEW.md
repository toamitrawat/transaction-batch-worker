# Transaction Batch Worker - Project Overview

## What is This Project?

The Transaction Batch Worker is a **distributed transaction processing worker application** built with Spring Boot. It's designed to work as part of a larger system where a master application partitions large CSV transaction files and distributes the processing across multiple worker instances.

## High-Level Architecture

```
┌─────────────────┐    ┌──────────────┐    ┌─────────────────┐    ┌─────────────┐
│  Master App     │───▶│    Kafka     │───▶│  Worker App(s)  │───▶│  Oracle DB  │
│ (Partitioner)   │    │   Topics     │    │ (This Project)  │    │             │
└─────────────────┘    └──────────────┘    └─────────────────┘    └─────────────┘
                              │                       │
                              │                       ▼
                              │               ┌─────────────┐
                              │               │   AWS S3    │
                              └──────────────▶│ (CSV Files) │
                                              └─────────────┘
```

## How It Works

### 1. **Message-Driven Processing**
- The worker listens to a Kafka topic (`amit-transaction-partitions`)
- Each message contains metadata about a specific portion (partition) of a CSV file stored in S3
- Messages include: S3 bucket, file key, byte range (start-end), and partition number

### 2. **Byte-Range Downloads**
- Instead of downloading entire CSV files, the worker downloads only specific byte ranges
- This enables parallel processing of different parts of the same file
- Uses AWS S3's range request feature (`Range: bytes=start-end`)

### 3. **Spring Batch Processing**
- Uses Spring Batch for robust, chunk-oriented processing
- ItemReader streams CSV data from S3
- ItemProcessor validates and transforms data
- ItemWriter performs high-performance batch inserts using JdbcTemplate

### 4. **Database Operations**
- Saves processed transactions to Oracle database using JdbcTemplate
- Batch inserts with native JDBC (2-3x faster than JPA)
- Chunk-oriented processing: commits every 200 records
- All operations are transactional for data consistency

### 5. **Reliable Message Processing**
- Uses manual Kafka acknowledgment
- Only acknowledges messages after successful Spring Batch job completion
- Failed processing triggers automatic retry by Kafka
- Skip mechanism handles up to 100 invalid records per partition

## Key Benefits

### **Scalability**
- Multiple worker instances can run simultaneously
- Kafka automatically distributes partitions across workers
- Each worker processes different byte ranges of the same file

### **Fault Tolerance**
- Failed messages are automatically retried
- Invalid CSV records don't stop entire partition processing
- Database transactions ensure data consistency

### **Resource Efficiency**
- Downloads only needed data portions from S3
- Processes data in streaming fashion (doesn't load entire files)
- Connection pooling optimizes database access

### **Monitoring & Observability**
- Comprehensive logging at debug and info levels
- Error tracking with full context
- Processing metrics (record counts, timing)

## Technology Stack

| Component | Technology | Purpose |
|-----------|------------|---------|
| **Framework** | Spring Boot 3.4.11 | Application framework |
| **Batch Processing** | Spring Batch | Chunk-oriented processing framework |
| **Messaging** | Apache Kafka (3 concurrent consumers) | Distributed message queue |
| **Database** | Oracle 21c XE (READ_COMMITTED) | Transaction storage |
| **Data Access** | JdbcTemplate | High-performance batch inserts |
| **Cloud Storage** | AWS S3 | CSV file storage |
| **CSV Processing** | OpenCSV | CSV parsing library |
| **Connection Pool** | HikariCP | Database connection management |
| **Build Tool** | Maven | Dependency management |
| **Java Version** | Java 21 | Runtime environment |

## Real-World Use Case

Imagine you have a **10GB CSV file** with millions of transaction records:

1. **Master Application** uploads the file to S3 and analyzes it
2. **Master** divides the file into logical partitions (e.g., 100MB chunks)
3. **Master** sends partition metadata to Kafka (one message per partition)
4. **Multiple Workers** (this application) pick up different partitions
5. **Each Worker** downloads only its assigned byte range from S3
6. **Workers** process CSV records in parallel and save to database
7. **Result**: 10GB file processed in parallel instead of sequentially

## Configuration Requirements

### Database
- Oracle Database 21c with transaction table
- Connection pool configured for concurrent access
- Shared with master application (same table structure)

### Kafka
- Kafka cluster accessible by both master and workers
- Topic: `amit-transaction-partitions`
- Consumer group: `transaction-workers`

### AWS
- S3 bucket with CSV files
- IAM credentials with S3 read permissions
- Regional configuration (ap-south-1)

## Next Steps

- See [SETUP_GUIDE.md](SETUP_GUIDE.md) for installation instructions
- See [API_DOCUMENTATION.md](API_DOCUMENTATION.md) for technical details
- See [TROUBLESHOOTING.md](TROUBLESHOOTING.md) for common issues