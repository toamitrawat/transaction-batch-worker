# Transaction Batch Worker - Setup Guide

## Prerequisites

### System Requirements
- **Java**: OpenJDK 21 or higher
- **Maven**: 3.6+ for building the project
- **Memory**: Minimum 2GB RAM (4GB recommended)
- **Storage**: 500MB for application + dependencies

### External Dependencies
- **Kafka Cluster**: Running and accessible
- **Oracle Database**: 21c XE with proper schema
- **AWS Account**: With S3 access configured
- **Master Application**: Running to produce partition messages

## Installation Steps

### 1. Clone and Build

```bash
# Clone the repository
git clone <repository-url>
cd transaction-batch-worker

# Build the project
mvn clean compile
mvn clean package
```

### 2. Database Setup

Create the transaction table in Oracle:

```sql
-- Connect to Oracle as your application user
sqlplus amit/Welcome123@localhost:1521/XEPDB1

-- Create the transaction table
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

-- Create batch job statistics table
CREATE TABLE BATCH_JOB_STATS (
    ID NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    JOB_EXECUTION_ID NUMBER NOT NULL,
    JOB_INSTANCE_ID NUMBER,
    JOB_NAME VARCHAR2(255),
    STATUS VARCHAR2(50),
    START_TIME TIMESTAMP,
    END_TIME TIMESTAMP,
    DURATION_SECONDS NUMBER,
    READ_COUNT NUMBER,
    WRITE_COUNT NUMBER,
    SKIP_COUNT NUMBER,
    EXIT_CODE VARCHAR2(255),
    EXIT_MESSAGE CLOB,
    BUCKET_NAME VARCHAR2(255),
    FILE_KEY VARCHAR2(500),
    BYTE_RANGE VARCHAR2(100),
    PARTITION_NUMBER NUMBER,
    JOB_EXECUTION_ID_STR VARCHAR2(100),
    STEP_EXECUTION_ID NUMBER,
    COMMIT_COUNT NUMBER,
    ROLLBACK_COUNT NUMBER,
    FILTER_COUNT NUMBER,
    CREATED_AT TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Grant necessary permissions
GRANT SELECT, INSERT, UPDATE, DELETE ON TRANSACTION TO amit;
GRANT SELECT, INSERT ON BATCH_JOB_STATS TO amit;

-- Create indexes for performance
CREATE INDEX IDX_CUSTOMER_ID ON TRANSACTION(CUSTOMER_ID);
CREATE INDEX IDX_TRANSACTION_DATE ON TRANSACTION(TRANSACTION_DATE);
CREATE INDEX IDX_JOB_EXEC_ID ON BATCH_JOB_STATS(JOB_EXECUTION_ID);
CREATE INDEX IDX_JOB_STATUS ON BATCH_JOB_STATS(STATUS);
CREATE INDEX IDX_JOB_START_TIME ON BATCH_JOB_STATS(START_TIME);
```

**Note**: Spring Batch will automatically create its metadata tables (BATCH_JOB_INSTANCE, BATCH_JOB_EXECUTION, etc.) on first startup.

### 3. Kafka Setup

Ensure Kafka is running with the required topic:

```bash
# Create the topic (if not already created by master)
kafka-topics.sh --create \
  --topic amit-transaction-partitions \
  --bootstrap-server localhost:29092 \
  --partitions 3 \
  --replication-factor 1

# Verify topic exists
kafka-topics.sh --list --bootstrap-server localhost:29092
```

### 4. AWS Configuration

Set up AWS credentials using one of these methods:

#### Option A: Environment Variables
```bash
export AWS_ACCESS_KEY_ID=your_access_key
export AWS_SECRET_ACCESS_KEY=your_secret_key
export AWS_DEFAULT_REGION=ap-south-1
```

#### Option B: AWS CLI Configuration
```bash
aws configure
# Enter your credentials when prompted
```

#### Option C: IAM Role (for EC2 deployment)
Attach an IAM role with S3 read permissions to your EC2 instance.

### 5. Application Configuration

Update `src/main/resources/application.yml`:

```yaml
spring:
  datasource:
    url: jdbc:oracle:thin:@localhost:1521/XEPDB1
    username: amit
    password: Welcome123
    hikari:
      transaction-isolation: TRANSACTION_READ_COMMITTED
      maximum-pool-size: 10
      minimum-idle: 2
  
  kafka:
    bootstrap-servers: localhost:29092
    consumer:
      group-id: transaction-workers
      enable-auto-commit: false
      properties:
        max.poll.interval.ms: 43200000  # 12 hours for long-running jobs
        session.timeout.ms: 300000       # 5 minutes
        heartbeat.interval.ms: 60000     # 1 minute
  
  batch:
    job:
      enabled: false  # Disable automatic job execution
    jdbc:
      initialize-schema: never  # Manual table creation

aws:
  region: ap-south-1

kafka:
  topic:
    partition: amit-transaction-partitions

csv:
  delimiter: "#"        # CSV field delimiter
  skip-header: true     # Skip header row

server:
  port: 8085

logging:
  level:
    com.transaction.batch.worker: DEBUG
  file:
    name: logs/transaction-batch-worker.log
```

**Important Configuration Notes:**

- **Database URL**: Update host/port if Oracle is on different server
- **Transaction Isolation**: READ_COMMITTED prevents ORA-08177 serialization errors
- **Connection Pool**: maximum-pool-size=10 for concurrent processing
- **Kafka Bootstrap Servers**: Update if Kafka cluster is remote
- **Max Poll Interval**: 12 hours allows long-running batch jobs
- **Consumer Group ID**: Keep same across all worker instances for load balancing
- **Kafka Concurrency**: 3 concurrent consumers configured in KafkaConsumerConfig
- **AWS Region**: Must match your S3 bucket region
- **CSV Delimiter**: Change from "#" to "," or "|" as needed
- **Server Port**: Change if port 8085 is occupied
- **Batch Job Enabled**: false to prevent automatic startup execution

## Running the Application

### Development Mode
```bash
mvn spring-boot:run
```

### Production Mode
```bash
# Build executable JAR
mvn clean package

# Run the JAR
java -jar target/transaction-batch-worker-1.0.0.jar

# Or with custom configuration
java -jar target/transaction-batch-worker-1.0.0.jar --spring.config.location=file:./custom-application.yml
```

### Running Multiple Workers
To scale processing, run multiple instances:

```bash
# Terminal 1
java -jar target/transaction-batch-worker-1.0.0.jar --server.port=8085

# Terminal 2  
java -jar target/transaction-batch-worker-1.0.0.jar --server.port=8086

# Terminal 3
java -jar target/transaction-batch-worker-1.0.0.jar --server.port=8087
```

All instances will join the same Kafka consumer group and automatically distribute workload.

## Verification Steps

### 1. Check Application Startup
Look for these log messages:
```
Started WorkerApplication in X.XXX seconds
Kafka consumer started for topic: amit-transaction-partitions
Connected to Oracle database: jdbc:oracle:thin:@localhost:1521/XEPDB1
```

### 2. Test Kafka Connectivity
```bash
# Check consumer group
kafka-consumer-groups.sh --bootstrap-server localhost:29092 --describe --group transaction-workers
```

### 3. Test Database Connection
```sql
-- Verify table exists and is accessible
SELECT COUNT(*) FROM TRANSACTION;
```

### 4. Test AWS S3 Access
The application will log S3 access when processing partitions. Monitor logs for:
```
Successfully downloaded X bytes from s3://bucket/key
```

## Common Configuration Issues

### Database Connection Issues
```yaml
# Add connection pool settings if needed
spring:
  datasource:
    hikari:
      maximum-pool-size: 10
      connection-timeout: 30000
      idle-timeout: 600000
```

### Kafka Connection Issues
```yaml
# Add security settings if Kafka requires authentication
spring:
  kafka:
    consumer:
      security:
        protocol: SASL_SSL
      sasl:
        mechanism: PLAIN
        jaas:
          config: org.apache.kafka.common.security.plain.PlainLoginModule required username="user" password="pass";
```

### AWS Region Issues
Ensure your AWS region matches your S3 bucket:
```yaml
aws:
  region: us-east-1  # Change to your bucket's region
```

## Deployment Considerations

### For Production
1. **Use external configuration files** instead of embedded application.yml
2. **Set up proper logging** with log rotation
3. **Configure monitoring** with Spring Boot Actuator
4. **Use environment variables** for sensitive data
5. **Set up health checks** for container orchestration

### For Docker
```dockerfile
FROM openjdk:21-jre-slim
COPY target/transaction-batch-worker-1.0.0.jar app.jar
EXPOSE 8085
ENTRYPOINT ["java","-jar","/app.jar"]
```

### For Kubernetes
Use ConfigMaps for configuration and Secrets for sensitive data:
```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: transaction-worker
spec:
  replicas: 3
  selector:
    matchLabels:
      app: transaction-worker
  template:
    metadata:
      labels:
        app: transaction-worker
    spec:
      containers:
      - name: worker
        image: transaction-batch-worker:1.0.0
        ports:
        - containerPort: 8085
        env:
        - name: SPRING_PROFILES_ACTIVE
          value: production
```

## Next Steps

- See [API_DOCUMENTATION.md](API_DOCUMENTATION.md) for detailed technical information
- See [TROUBLESHOOTING.md](TROUBLESHOOTING.md) if you encounter issues
- See [MONITORING.md](MONITORING.md) for monitoring and observability setup