# Transaction Batch Worker

A Spring Boot worker application that processes large CSV transaction files in a distributed manner using **Spring Batch framework**. It consumes partition metadata from Kafka and processes specific byte ranges from S3, enabling parallel processing of massive datasets with enhanced job management, monitoring, and fault tolerance.

## 🚀 Quick Start

```bash
# Build the project
mvn clean package

# Run the application
java -jar target/transaction-batch-worker-1.0.0.jar
```

## 📚 Complete Documentation

This project includes comprehensive documentation covering all aspects of setup, operation, and troubleshooting:

### 📖 Core Documentation
- **[📋 Project Overview](docs/PROJECT_OVERVIEW.md)** - System architecture and use cases
- **[⚙️ Setup Guide](docs/SETUP_GUIDE.md)** - Complete installation instructions
- **[🔧 API Documentation](docs/API_DOCUMENTATION.md)** - Technical implementation details
- **[🏗️ Architecture Guide](docs/ARCHITECTURE.md)** - Design patterns and scalability
- **[🚀 Spring Batch Integration](docs/SPRING_BATCH_INTEGRATION.md)** - Spring Batch framework guide

### 🔧 Operations Documentation  
- **[📊 Monitoring Guide](docs/MONITORING.md)** - Metrics, logging, and dashboards
- **[🩺 Troubleshooting Guide](docs/TROUBLESHOOTING.md)** - Common issues and solutions

## 💡 Key Features

- **� Spring Batch Framework**: Enterprise-grade batch processing with job management
- **�🔄 Distributed Processing**: Multiple workers process different file portions simultaneously
- **📡 Byte-Range Downloads**: Downloads only required data chunks from S3
- **🔒 Reliable Messaging**: Manual Kafka acknowledgment with automatic retry
- **⚡ Batch Operations**: Optimized database bulk inserts for performance
- **🛡️ Fault Tolerance**: Comprehensive error handling and recovery
- **📊 Job Monitoring**: Built-in job execution tracking and metrics

## 🏗️ System Architecture

```mermaid
graph LR
    A[Master App] -->|Partition Metadata| B[Kafka Topic]
    B -->|Messages| C[Worker Apps]
    C -->|Byte Range Request| D[AWS S3]
    C -->|Parsed Transactions| E[Oracle Database]
    D -->|CSV Data Chunk| C
```

## 🛠️ Technology Stack

| Component | Technology | Purpose |
|-----------|------------|---------|
| **Framework** | Spring Boot 3.4.11 | Application foundation |
| **Batch Processing** | Spring Batch | Job management and execution |
| **Runtime** | Java 21 | Execution environment |
| **Messaging** | Apache Kafka (3 concurrent consumers) | Distributed message queue |
| **Database** | Oracle 21c XE | Transaction storage |
| **Storage** | AWS S3 | CSV file repository |
| **Build** | Maven | Dependency management |

## ⚡ Configuration Example
```yaml
spring:
  datasource:
    url: jdbc:oracle:thin:@localhost:1521/XEPDB1
    username: amit
    password: Welcome123
    hikari:
      transaction-isolation: TRANSACTION_READ_COMMITTED
      maximum-pool-size: 10
  
  kafka:
    bootstrap-servers: localhost:29092
    consumer:
      group-id: transaction-workers
      enable-auto-commit: false
      properties:
        max.poll.interval.ms: 43200000  # 12 hours

# CSV Processing Configuration  
csv:
  delimiter: "#"           # Configurable: "#", ",", "|", "\t", etc.
  skip-header: true        # Skip header row if present
  expected-field-count: 8  # Number of fields per record

aws:
  region: ap-south-1

kafka:
  topic:
    partition: amit-transaction-partitions
```

## 🔄 Processing Flow

1. **📨 Receive Message**: Kafka delivers partition metadata
2. **🚀 Launch Batch Job**: Spring Batch job initiated with partition parameters
3. **⬇️ Download Data**: ItemReader fetches specific byte range from S3
4. **📄 Parse CSV**: ItemProcessor converts CSV records to Transaction entities  
5. **💾 Save Data**: ItemWriter performs batch insert to Oracle database
6. **✅ Acknowledge**: Confirm successful job completion

## 🚀 Running the Application

### Development
```bash
mvn spring-boot:run
```

### Production
```bash
mvn clean package
java -jar target/transaction-batch-worker-1.0.0.jar
```

### Multiple Workers (Scaling)
```bash
# Terminal 1
java -jar target/transaction-batch-worker-1.0.0.jar --server.port=8085

# Terminal 2  
java -jar target/transaction-batch-worker-1.0.0.jar --server.port=8086

# Terminal 3
java -jar target/transaction-batch-worker-1.0.0.jar --server.port=8087
```

## 🔍 Monitoring

The application provides comprehensive monitoring capabilities:

- **Health Checks**: `/actuator/health`
- **Application Metrics**: `/actuator/metrics` 
- **Detailed Logging**: Configurable log levels
- **Processing Statistics**: Record counts and timing

See the [Monitoring Guide](docs/MONITORING.md) for complete setup instructions.

## 🛡️ Error Handling

- **Message Retry**: Failed messages automatically retry via Kafka
- **Data Validation**: Invalid CSV records logged and skipped
- **Graceful Degradation**: Processing continues despite individual record failures
- **Transaction Safety**: Database rollback on partition processing failure

## 🔗 Integration

### With Master Application
- Shares Kafka topic: `amit-transaction-partitions`
- Compatible `PartitionData` message format
- Same Oracle database and table structure
- Identical S3 access requirements

### Scaling Considerations
- **Horizontal**: Add more worker instances for higher throughput
- **Vertical**: Increase memory/CPU for faster processing per worker
- **Database**: Connection pool tuning for concurrent access
- **Kafka**: Topic partition count affects maximum parallelism

## 📋 CSV Format

The application supports **configurable CSV delimiters**. Default format with `#` delimiter:
```csv
customerId#trans_num#transaction_id#transaction_date#withdrawal_amount#deposit_amount#transaction_type#balance
673440#245894#MGEIQ3RW9Q#2021-12-23#4459.12#3011.44#CREDIT#70945.54
401004#747963#Q2M88DH64S#2022-11-11#8775.47#1224.05#DEBIT#41002.02
```

### Alternative Formats Supported
Simply change the `csv.delimiter` property:

**Comma-separated (CSV):**
```yaml
csv.delimiter: ","
```
```csv
customerId,trans_num,transaction_id,transaction_date,withdrawal_amount,deposit_amount,transaction_type,balance
673440,245894,MGEIQ3RW9Q,2021-12-23,4459.12,3011.44,CREDIT,70945.54
```

**Pipe-separated (PSV):**
```yaml
csv.delimiter: "|"
```
```csv
customerId|trans_num|transaction_id|transaction_date|withdrawal_amount|deposit_amount|transaction_type|balance
673440|245894|MGEIQ3RW9Q|2021-12-23|4459.12|3011.44|CREDIT|70945.54
```

**Tab-separated (TSV):**
```yaml
csv.delimiter: "\t"
```

## 🗄️ Database Schema

```sql
CREATE TABLE TRANSACTION (
    TRANSACTION_ID VARCHAR2(255) PRIMARY KEY,
    CUSTOMER_ID VARCHAR2(255),
    TRANS_NUM VARCHAR2(255),
    TRANSACTION_DATE DATE,
    WITHDRAWAL_AMOUNT NUMBER(15,2),
    DEPOSIT_AMOUNT NUMBER(15,2),
    TRANSACTION_TYPE VARCHAR2(255),
    BALANCE NUMBER(15,2)
);
```

## 🤝 Contributing

1. Follow the existing code style and patterns
2. Add tests for new functionality
3. Update documentation for any changes
4. Ensure all tests pass before submitting

## 📝 License

This project is licensed under the MIT License - see the LICENSE file for details.

---

**📚 For detailed information, please refer to the comprehensive documentation in the [docs](docs/) directory.**