# Transaction Batch Worker Documentation

## Overview

The Transaction Batch Worker is a Spring Boot 3.4.11 / Spring Batch 5.2.4 application that processes large CSV transaction files in a distributed manner using byte-range partitioning. A master application splits S3 CSV files into byte ranges and publishes `PartitionData` messages to Kafka. Each worker consumes messages, runs a Spring Batch job synchronously, and ACKs the Kafka offset only after confirmed completion.

---

## Documentation Structure

### Core Documentation

- **[Project Overview](PROJECT_OVERVIEW.md)** - High-level system overview and use cases
- **[Setup Guide](SETUP_GUIDE.md)** - Complete installation and configuration instructions
- **[API Documentation](API_DOCUMENTATION.md)** - Component reference and technical details
- **[Architecture Guide](ARCHITECTURE.md)** - System design and architectural patterns
- **[Spring Batch Integration](SPRING_BATCH_INTEGRATION.md)** - Spring Batch framework integration guide
- **[CSV Configuration Guide](CSV_CONFIGURATION_GUIDE.md)** - Configurable CSV processing options

### Operations Documentation

- **[Monitoring Guide](MONITORING.md)** - Metrics, logging, and observability setup
- **[Troubleshooting Guide](TROUBLESHOOTING.md)** - Common issues and resolution steps

---

## Quick Start

1. **Prerequisites**: Java 21, Maven 3.6+, Kafka, Oracle DB, AWS S3 access
2. **Build**: `mvn clean package -DskipTests`
3. **Configure**: Update `src/main/resources/application.yml` — see [Setup Guide](SETUP_GUIDE.md)
4. **Run**: `java -jar target/transaction-batch-worker-1.0.0.jar`
5. **Verify**: `curl http://localhost:8085/api/health`

---

## Key Features

| Feature | Implementation |
|---|---|
| **Reliable delivery** | Kafka ACK fires only after `ExitStatus.COMPLETED`; no silent data loss |
| **Dead Letter Topic** | Permanently failing messages routed to `amit-transaction-partitions.DLT` after 4 attempts |
| **Idempotent reprocessing** | SHA-256 idempotency key prevents duplicate processing of redelivered Kafka messages |
| **Parallel processing** | 3 concurrent Kafka listener threads per worker instance |
| **Distributed scaling** | Multiple worker instances share `transaction-workers-1` consumer group |
| **Byte-range S3 reads** | Only the assigned partition is downloaded — not the entire file |
| **Oracle error logging** | Constraint violations routed to `ERR$_TRANSACTION` via `LOG ERRORS`; job continues |
| **Job observability** | `BATCH_JOB_STATS` + REST API for per-job metrics; `GET /api/jobs/running` for live in-progress visibility |
| **Configurable CSV** | Delimiter, header skip, and field count are all configurable |

---

## Technology Stack

| Component | Technology | Version |
|---|---|---|
| Framework | Spring Boot | 3.4.11 |
| Batch Processing | Spring Batch | 5.2.4 |
| Java | OpenJDK | 21 |
| Messaging | Apache Kafka | 3.x |
| Database | Oracle | 21c XE |
| Cloud Storage | AWS S3 | (AWS SDK v2) |
| Build Tool | Maven | 3.6+ |

---

## System Flow

```
Master App
  └── publishes PartitionData → Kafka (amit-transaction-partitions)
                                         │
                              3 concurrent listeners
                                         │
                              BatchJobService.processPartitionWithBatch()
                              (syncJobLauncher — blocks until COMPLETED)
                                         │
                              Spring Batch Job
                              ├── S3CsvItemReader (byte-range stream)
                              ├── TransactionItemProcessor (validate + transform)
                              └── TransactionItemWriter (JDBC batch + LOG ERRORS)
                                         │
                              ┌──────────┴──────────┐
                         COMPLETED               FAILED/STOPPED
                              │                       │
                         Kafka ACK            rethrow exception
                                                       │
                                         DefaultErrorHandler
                                         FixedBackOff(5s, 3 retries)
                                                       │
                                              after 4 total attempts
                                                       │
                                         amit-transaction-partitions.DLT
                                         consumeDeadLetter() → ERROR log
```

---

## REST API Reference

| Method | Endpoint | Purpose |
|---|---|---|
| GET | `/api/health` | Health check |
| GET | `/api/info` | Application info |
| GET | `/api/stats` | All job statistics |
| GET | `/api/stats/{jobExecutionId}` | Specific job stats |
| GET | `/api/stats/file/{fileName}` | Aggregated stats per file (`runningPartitions`, `IN_PROGRESS` status) |
| GET | `/api/jobs/running` | Count + details of currently running jobs |
| GET | `/api/jobs/failed` | Failed jobs list |
| POST | `/api/jobs/restart/{jobExecutionId}` | Restart a failed job |

Note: Spring Boot Actuator is not included. These are custom endpoints implemented in `BatchJobStatsController`, `BatchJobManagementController`, and `HealthController`.

---

## Related Projects

- **transaction-batch-master** — master application that partitions S3 files and publishes to Kafka
- Shared Oracle database schema (`TRANSACTION`, `ERR$_TRANSACTION`, `BATCH_JOB_*`, `BATCH_JOB_STATS`)
- Common Kafka topic: `amit-transaction-partitions`

---

**Need Help?**
- [Troubleshooting Guide](TROUBLESHOOTING.md) for common issues including DLT and ORA-08177
- [Setup Guide](SETUP_GUIDE.md) for configuration help
- [Monitoring Guide](MONITORING.md) for observability and alerting
