# Transaction Batch Worker - Setup Guide

## Prerequisites

### System Requirements
- **Java**: OpenJDK 21 or higher
- **Maven**: 3.6+ for building the project
- **Memory**: Minimum 2GB RAM (4GB recommended for large partitions)
- **Storage**: 500MB for application + dependencies

### External Dependencies
- **Kafka Cluster**: Running and accessible
- **Oracle Database**: 21c XE with proper schema
- **AWS Account**: With S3 read access configured
- **Master Application**: Running to produce partition messages

---

## Installation Steps

### 1. Clone and Build

```bash
git clone <repository-url>
cd transaction-batch-worker

# Compile (verify no errors)
mvn compile

# Build JAR (skip integration tests — require live Oracle + Kafka)
mvn clean package -DskipTests

# Run unit tests only
mvn test -Dtest=TransactionItemProcessorTest
```

### 2. Database Setup

```sql
-- Connect to Oracle
sqlplus <username>/<password>@localhost:1521/XEPDB1

-- Main transaction table
CREATE TABLE TRANSACTION (
    TRANSACTION_ID    VARCHAR2(255) PRIMARY KEY,
    CUSTOMER_ID       VARCHAR2(255),
    TRANS_NUM         VARCHAR2(255),
    TRANSACTION_DATE  DATE,
    WITHDRAWAL_AMOUNT NUMBER(15,2),
    DEPOSIT_AMOUNT    NUMBER(15,2),
    TRANSACTION_TYPE  VARCHAR2(255),
    BALANCE           NUMBER(15,2)
);

-- DML error logging table (captures constraint violations via LOG ERRORS)
EXEC DBMS_ERRLOG.CREATE_ERROR_LOG('TRANSACTION', 'ERR$_TRANSACTION');

-- Batch job statistics table
CREATE TABLE BATCH_JOB_STATS (
    ID                  NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    JOB_EXECUTION_ID    NUMBER NOT NULL,
    JOB_INSTANCE_ID     NUMBER,
    JOB_NAME            VARCHAR2(255),
    STATUS              VARCHAR2(50),
    START_TIME          TIMESTAMP,
    END_TIME            TIMESTAMP,
    DURATION_SECONDS    NUMBER,
    READ_COUNT          NUMBER,
    WRITE_COUNT         NUMBER,
    SKIP_COUNT          NUMBER,
    ORACLE_ERROR_COUNT  NUMBER,
    EXIT_CODE           VARCHAR2(255),
    EXIT_MESSAGE        CLOB,
    BUCKET_NAME         VARCHAR2(255),
    FILE_KEY            VARCHAR2(500),
    BYTE_RANGE          VARCHAR2(100),
    PARTITION_NUMBER    NUMBER,
    JOB_EXECUTION_ID_STR VARCHAR2(100),
    STEP_EXECUTION_ID   NUMBER,
    COMMIT_COUNT        NUMBER,
    ROLLBACK_COUNT      NUMBER,
    FILTER_COUNT        NUMBER,
    CREATED_AT          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Indexes
CREATE INDEX IDX_CUSTOMER_ID    ON TRANSACTION(CUSTOMER_ID);
CREATE INDEX IDX_TXN_DATE       ON TRANSACTION(TRANSACTION_DATE);
CREATE INDEX IDX_JOB_EXEC_ID    ON BATCH_JOB_STATS(JOB_EXECUTION_ID);
CREATE INDEX IDX_JOB_STATUS     ON BATCH_JOB_STATS(STATUS);
CREATE INDEX IDX_JOB_START_TIME ON BATCH_JOB_STATS(START_TIME);
```

**Note**: Spring Batch will automatically create its metadata tables (`BATCH_JOB_INSTANCE`, `BATCH_JOB_EXECUTION`, etc.) on first startup (controlled by `spring.batch.jdbc.initialize-schema`; set to `always` for first run, then change to `never`).

### 3. Kafka Setup

```bash
# Create main partition topic
kafka-topics.sh --create \
  --topic amit-transaction-partitions \
  --bootstrap-server localhost:29092 \
  --partitions 3 \
  --replication-factor 1

# The DLT topic is created automatically by DeadLetterPublishingRecoverer
# on first DLT delivery. To create it manually:
kafka-topics.sh --create \
  --topic amit-transaction-partitions.DLT \
  --bootstrap-server localhost:29092 \
  --partitions 1 \
  --replication-factor 1

# Verify topics
kafka-topics.sh --list --bootstrap-server localhost:29092
```

### 4. AWS Configuration

Choose one of the following credential methods:

#### Option A: Environment Variables (recommended for local dev)
```bash
export AWS_ACCESS_KEY_ID=your_access_key
export AWS_SECRET_ACCESS_KEY=your_secret_key
export AWS_DEFAULT_REGION=ap-south-1
```

#### Option B: AWS CLI Profile
```bash
aws configure
# Enter credentials when prompted
```

#### Option C: IAM Role (recommended for production on EC2)
Attach an IAM role with the following policy to your EC2 instance:
```json
{
  "Effect": "Allow",
  "Action": ["s3:GetObject", "s3:GetObjectVersion"],
  "Resource": "arn:aws:s3:::your-bucket/*"
}
```

### 5. Application Configuration

Edit `src/main/resources/application.yml`:

```yaml
spring:
  datasource:
    url: jdbc:oracle:thin:@localhost:1521/XEPDB1
    username: ${DB_USERNAME}        # use env vars or secrets manager in production
    password: ${DB_PASSWORD}
    hikari:
      transaction-isolation: TRANSACTION_READ_COMMITTED
      maximum-pool-size: 10
      minimum-idle: 2
      auto-commit: false

  kafka:
    bootstrap-servers: localhost:29092
    consumer:
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      auto-offset-reset: earliest
      enable-auto-commit: false
      properties:
        spring.json.trusted.packages: "com.transaction.batch.worker.model"

  batch:
    job:
      enabled: false              # Disable automatic startup execution
    jdbc:
      initialize-schema: never    # Tables already created manually

aws:
  region: ap-south-1             # Must match your S3 bucket's region

kafka:
  topic:
    partition: amit-transaction-partitions
  consumer:
    group-id: transaction-workers-1
    retry-attempts: 3            # Retries before routing to DLT (total = 1 + 3 = 4 attempts)
    retry-backoff-ms: 5000       # Milliseconds between retries

csv:
  delimiter: "#"                 # CSV field delimiter: "#", ",", "|", "\t"
  skip-header: true              # Skip first row as header
  expected-field-count: 8        # Fields per record (validated in processor)

server:
  port: 8085

logging:
  level:
    com.transaction.batch.worker: INFO
    org.springframework.kafka: INFO
    org.springframework.batch: INFO
  file:
    name: logs/transaction-batch-worker.log
```

**Key configuration notes**:

| Property | Value | Why |
|---|---|---|
| `transaction-isolation` | `TRANSACTION_READ_COMMITTED` | Prevents ORA-08177 with concurrent Spring Batch metadata inserts |
| `enable-auto-commit` | `false` | Manual ACK — ACK fires only after confirmed COMPLETED status |
| `max.poll.interval.ms` | `1800000` (30 min) | Listener thread holds offset during entire synchronous job run |
| `session.timeout.ms` | `300000` (5 min) | Broker-level heartbeat timeout |
| `retry-attempts` | `3` | 1 original + 3 retries = 4 total before DLT routing |
| `initialize-schema` | `never` | Batch tables created manually; prevents accidental recreation |

---

## Running the Application

### Development
```bash
mvn spring-boot:run
```

### Production
```bash
mvn clean package -DskipTests
java -jar target/transaction-batch-worker-1.0.0.jar
```

### With Custom Config File
```bash
java -jar target/transaction-batch-worker-1.0.0.jar \
  --spring.config.location=file:./custom-application.yml
```

### Running Multiple Workers (Horizontal Scaling)
```bash
# Each instance joins the same consumer group
java -jar target/transaction-batch-worker-1.0.0.jar --server.port=8085
java -jar target/transaction-batch-worker-1.0.0.jar --server.port=8086
java -jar target/transaction-batch-worker-1.0.0.jar --server.port=8087
```

Kafka automatically distributes topic partitions across all instances in `transaction-workers-1`.

---

## Verification Steps

### 1. Application Startup
```
INFO - Started WorkerApplication in X.XXX seconds
INFO - Kafka consumer started for topic: amit-transaction-partitions
INFO - JobRepository configured with ISOLATION_READ_COMMITTED for Oracle compatibility
```

### 2. Health Check
```bash
curl http://localhost:8085/api/health
# Expected: {"status":"UP"}
```

### 3. Kafka Connectivity
```bash
kafka-consumer-groups.sh --bootstrap-server localhost:29092 \
  --describe --group transaction-workers-1
# Should show 3 active members (one per listener thread)
```

### 4. Database Connection
```sql
SELECT COUNT(*) FROM TRANSACTION;
SELECT COUNT(*) FROM BATCH_JOB_STATS;
```

### 5. End-to-End Test
Send a test `PartitionData` message to `amit-transaction-partitions` and observe:
```
INFO  - Received partition data: partition=1, bytes=0-1000, file=s3://bucket/file.csv
INFO  - Starting batch job for partition 1
INFO  - Batch job completed successfully for partition 1 (executionId=1)
INFO  - Acknowledged Kafka message for partition 1
```

---

## Common Configuration Issues

### Database Connection Timeout
```yaml
spring:
  datasource:
    hikari:
      connection-timeout: 30000   # 30 seconds to acquire a connection
      idle-timeout: 600000        # 10 minutes before idle connection is removed
      max-lifetime: 1800000       # 30 minutes max connection lifetime
```

### Kafka SASL/SSL Authentication
```yaml
spring:
  kafka:
    consumer:
      security:
        protocol: SASL_SSL
      sasl:
        mechanism: PLAIN
        jaas:
          config: >
            org.apache.kafka.common.security.plain.PlainLoginModule required
            username="user" password="pass";
```

### AWS Region Mismatch
```yaml
aws:
  region: us-east-1   # must match the region where your S3 bucket resides
```

---

## Deployment Considerations

### Docker

```dockerfile
FROM eclipse-temurin:21-jre-alpine
COPY target/transaction-batch-worker-1.0.0.jar app.jar
EXPOSE 8085
ENTRYPOINT ["java", "-Xmx2g", "-jar", "/app.jar"]
```

```bash
docker build -t transaction-batch-worker:1.0.0 .
docker run -p 8085:8085 \
  -e DB_USERNAME=amit \
  -e DB_PASSWORD=secret \
  -e AWS_ACCESS_KEY_ID=... \
  -e AWS_SECRET_ACCESS_KEY=... \
  transaction-batch-worker:1.0.0
```

### Kubernetes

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
        - name: DB_USERNAME
          valueFrom:
            secretKeyRef:
              name: db-credentials
              key: username
        - name: DB_PASSWORD
          valueFrom:
            secretKeyRef:
              name: db-credentials
              key: password
        livenessProbe:
          httpGet:
            path: /api/health
            port: 8085
          initialDelaySeconds: 30
          periodSeconds: 30
```

---

## Next Steps

- See [API_DOCUMENTATION.md](API_DOCUMENTATION.md) for component details
- See [TROUBLESHOOTING.md](TROUBLESHOOTING.md) for common issues
- See [MONITORING.md](MONITORING.md) for observability setup
