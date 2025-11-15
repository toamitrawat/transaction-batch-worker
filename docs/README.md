# Transaction Batch Worker Documentation

## Overview

The Transaction Batch Worker is a Spring Boot application designed to process large CSV transaction files in a distributed manner. It works as part of a larger system where a master application partitions files and distributes processing across multiple worker instances.

## Documentation Structure

### 📖 Core Documentation

- **[Project Overview](docs/PROJECT_OVERVIEW.md)** - High-level system overview and use cases
- **[Setup Guide](docs/SETUP_GUIDE.md)** - Complete installation and configuration instructions  
- **[API Documentation](docs/API_DOCUMENTATION.md)** - Technical implementation details and APIs
- **[Architecture Guide](docs/ARCHITECTURE.md)** - System design and architectural patterns
- **[Spring Batch Integration](docs/SPRING_BATCH_INTEGRATION.md)** - Spring Batch framework integration guide
- **[CSV Configuration Guide](docs/CSV_CONFIGURATION_GUIDE.md)** - Configurable CSV processing options

### 🔧 Operations Documentation

- **[Monitoring Guide](docs/MONITORING.md)** - Metrics, logging, and observability setup
- **[Troubleshooting Guide](docs/TROUBLESHOOTING.md)** - Common issues and resolution steps

### 🚀 Quick Start

1. **Prerequisites**: Java 21, Maven 3.6+, Kafka, Oracle DB, AWS S3 access
2. **Build**: `mvn clean package` 
3. **Configure**: Update `application.yml` with your settings
4. **Run**: `java -jar target/transaction-batch-worker-1.0.0.jar`

### 💡 Key Features

- **Spring Batch Framework**: Enterprise-grade job management and execution tracking
- **Parallel Processing**: 3 concurrent Kafka consumers processing multiple partitions simultaneously
- **Distributed Processing**: Multiple workers process different parts of the same file
- **Byte-Range Downloads**: Downloads only needed portions from S3
- **Reliable Messaging**: Manual Kafka acknowledgment with 12-hour max poll interval
- **Optimized Database Operations**: Batch inserts with READ_COMMITTED isolation
- **Synchronized Job Launches**: Prevents ORA-08177 serialization conflicts
- **Batch Job Statistics**: Comprehensive tracking via BATCH_JOB_STATS table
- **Fault Tolerance**: Retry logic, skip mechanism, and detailed error logging
- **Configurable CSV Processing**: Support for multiple delimiters and header handling

### 🏗️ Technology Stack

| Component | Technology | Version |
|-----------|------------|---------|
| Framework | Spring Boot | 3.4.11 |
| Batch Processing | Spring Batch | Latest |
| Java | OpenJDK | 21 |
| Messaging | Apache Kafka | Latest (3 concurrent consumers) |
| Database | Oracle | 21c XE |
| Isolation Level | READ_COMMITTED | For concurrency |
| Cloud Storage | AWS S3 | Latest |
| Build Tool | Maven | 3.6+ |

### 📊 System Flow

```
Master App → Kafka Topic → Worker Apps → S3 Download → CSV Processing → Oracle DB
```

### 🔗 Related Projects

- **transaction-batch-master** - Master application that partitions files
- Shared Oracle database schema
- Common Kafka topic configuration

---

**Need Help?** 
- Check the [Troubleshooting Guide](docs/TROUBLESHOOTING.md) for common issues
- Review [Setup Guide](docs/SETUP_GUIDE.md) for configuration help
- See [API Documentation](docs/API_DOCUMENTATION.md) for technical details