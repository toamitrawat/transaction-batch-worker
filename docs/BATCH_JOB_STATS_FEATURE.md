# Batch Job Statistics Feature

## Overview
Comprehensive statistics tracking for batch job executions with database persistence and REST API access for operations team monitoring.

## Database Setup

### 1. Create the Stats Table
```sql
-- Run this SQL script in Oracle database
sqlplus user/password@database @docs/batch_job_stats_table.sql
```

This creates:
- `BATCH_JOB_STATS` table
- `BATCH_JOB_STATS_SEQ` sequence
- Indexes for faster queries

### 2. Verify Table Creation
```sql
SELECT table_name FROM user_tables WHERE table_name = 'BATCH_JOB_STATS';
```

## Statistics Collected

For each batch job execution, the following metrics are tracked:

| Metric | Description |
|--------|-------------|
| **Total Records Read** | Number of records read from S3 file |
| **Successfully Inserted** | Records inserted into TRANSACTION table |
| **Oracle Error Table Count** | Records logged in ERR$_TRANSACTION (constraint violations) |
| **Skipped Due to Transient Errors** | Records skipped after retry exhaustion |
| **Job Status** | COMPLETED, FAILED, STOPPED |
| **Duration** | Job execution time in seconds |
| **Chunk Size** | Records per transaction (200) |
| **Total Chunks Processed** | Number of commits |

## REST API Endpoints

### 1. Get Stats for Specific Job Execution
```http
GET /api/stats/{jobExecutionId}
```

**Example Request:**
```bash
curl http://localhost:8080/api/stats/123
```

**Example Response:**
```json
{
  "success": true,
  "stats": {
    "statsId": 1,
    "jobExecutionId": 123,
    "jobName": "transactionProcessingJob",
    "partitionNumber": 0,
    "fileName": "transactions_100mb.txt",
    "bucketName": "amit-transaction-files",
    "startByte": 0,
    "endByte": 52428821,
    "totalRecordsRead": 100000,
    "successfullyInserted": 98500,
    "oracleErrorTableCount": 1200,
    "skippedDueToTransientErrors": 300,
    "jobStatus": "COMPLETED",
    "startTime": "2025-11-14T10:00:00",
    "endTime": "2025-11-14T10:15:30",
    "durationSeconds": 930,
    "exitCode": "COMPLETED",
    "chunkSize": 200,
    "totalChunksProcessed": 500
  }
}
```

### 2. Get Aggregated Stats for Entire File (All Partitions)
```http
GET /api/stats/file/{fileName}
```

**Example Request:**
```bash
curl http://localhost:8080/api/stats/file/transactions_100mb.txt
```

**Example Response:**
```json
{
  "success": true,
  "fileName": "transactions_100mb.txt",
  "partitionCount": 3,
  "summary": {
    "totalRecordsRead": 10000000,
    "successfullyInserted": 8000000,
    "oracleErrorTableCount": 1500000,
    "skippedDueToTransientErrors": 500000,
    "successRate": 80.0
  },
  "partitions": [
    {
      "partitionNumber": 0,
      "totalRecordsRead": 3333333,
      "successfullyInserted": 2666666,
      ...
    },
    {
      "partitionNumber": 1,
      "totalRecordsRead": 3333333,
      "successfullyInserted": 2666667,
      ...
    },
    {
      "partitionNumber": 2,
      "totalRecordsRead": 3333334,
      "successfullyInserted": 2666667,
      ...
    }
  ]
}
```

### 3. Get All Stats (Latest First)
```http
GET /api/stats
```

**Example Request:**
```bash
curl http://localhost:8080/api/stats
```

## Database Queries

### Get Stats for Failed Jobs
```sql
SELECT * FROM BATCH_JOB_STATS 
WHERE JOB_STATUS = 'FAILED'
ORDER BY START_TIME DESC;
```

### Get Daily Processing Summary
```sql
SELECT 
    TRUNC(START_TIME) AS processing_date,
    COUNT(*) AS jobs_executed,
    SUM(SUCCESSFULLY_INSERTED) AS total_inserted,
    SUM(ORACLE_ERROR_TABLE_COUNT) AS total_errors,
    AVG(DURATION_SECONDS) AS avg_duration_sec
FROM BATCH_JOB_STATS
GROUP BY TRUNC(START_TIME)
ORDER BY processing_date DESC;
```

### Get File Processing Summary
```sql
SELECT 
    FILE_NAME,
    SUM(TOTAL_RECORDS_READ) AS total_read,
    SUM(SUCCESSFULLY_INSERTED) AS total_success,
    SUM(ORACLE_ERROR_TABLE_COUNT) AS total_oracle_errors,
    SUM(SKIPPED_TRANSIENT_ERRORS) AS total_transient_errors,
    COUNT(*) AS partition_count
FROM BATCH_JOB_STATS
WHERE FILE_NAME = 'transactions_100mb.txt'
GROUP BY FILE_NAME;
```

## UI Integration Example

For your operations team dashboard:

```javascript
// Fetch stats for a completed file processing
async function getFileStats(fileName) {
  const response = await fetch(`/api/stats/file/${fileName}`);
  const data = await response.json();
  
  if (data.success) {
    displayStats({
      totalRecords: data.summary.totalRecordsRead,
      successfulInserts: data.summary.successfullyInserted,
      dataErrors: data.summary.oracleErrorTableCount,
      transientErrors: data.summary.skippedDueToTransientErrors,
      successRate: data.summary.successRate
    });
  }
}
```

## Architecture

```
Batch Job Execution
        ↓
BatchJobStatsListener (afterJob)
        ↓
Collect Metrics:
  - Read from StepExecution
  - Query Oracle error table
  - Calculate duration
        ↓
BatchJobStatsRepository
        ↓
Save to BATCH_JOB_STATS table
        ↓
REST API (HealthController)
        ↓
Operations Team UI
```

## Benefits

1. **Real-time Visibility**: Immediately see processing results
2. **Error Analysis**: Separate data errors from infrastructure errors
3. **Performance Monitoring**: Track duration and throughput
4. **Audit Trail**: Complete history of all job executions
5. **Operational Insights**: Identify patterns in failures
6. **Success Rate Tracking**: Monitor data quality over time

## Notes

- Stats are automatically collected when each job completes
- No manual intervention needed
- Stats persist even if application restarts
- Query anytime via REST API or direct SQL
- Perfect for building operational dashboards
