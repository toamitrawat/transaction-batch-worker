-- ============================================================================
-- Batch Job Statistics Table
-- ============================================================================
-- Tracks detailed statistics for each batch job execution

CREATE TABLE BATCH_JOB_STATS (
    STATS_ID NUMBER PRIMARY KEY,
    JOB_EXECUTION_ID NUMBER NOT NULL,
    JOB_NAME VARCHAR2(100) NOT NULL,
    PARTITION_NUMBER NUMBER,
    FILE_NAME VARCHAR2(500),
    BUCKET_NAME VARCHAR2(200),
    START_BYTE NUMBER,
    END_BYTE NUMBER,
    
    -- Record counts
    TOTAL_RECORDS_READ NUMBER DEFAULT 0,
    SUCCESSFULLY_INSERTED NUMBER DEFAULT 0,
    ORACLE_ERROR_TABLE_COUNT NUMBER DEFAULT 0,
    SKIPPED_TRANSIENT_ERRORS NUMBER DEFAULT 0,
    
    -- Job execution details
    JOB_STATUS VARCHAR2(20),
    START_TIME TIMESTAMP,
    END_TIME TIMESTAMP,
    DURATION_SECONDS NUMBER,
    EXIT_CODE VARCHAR2(50),
    EXIT_DESCRIPTION VARCHAR2(2000),
    
    -- Additional metrics
    CHUNK_SIZE NUMBER,
    TOTAL_CHUNKS_PROCESSED NUMBER,
    FAILURE_REASON VARCHAR2(4000),
    
    -- Audit fields
    CREATED_DATE TIMESTAMP DEFAULT SYSTIMESTAMP,
    
    CONSTRAINT FK_BATCH_JOB_STATS_EXEC 
        FOREIGN KEY (JOB_EXECUTION_ID) 
        REFERENCES BATCH_JOB_EXECUTION(JOB_EXECUTION_ID)
);

-- Create sequence for STATS_ID
CREATE SEQUENCE BATCH_JOB_STATS_SEQ START WITH 1 INCREMENT BY 1;

-- Create index for faster queries
CREATE INDEX IDX_BATCH_JOB_STATS_EXEC ON BATCH_JOB_STATS(JOB_EXECUTION_ID);
CREATE INDEX IDX_BATCH_JOB_STATS_STATUS ON BATCH_JOB_STATS(JOB_STATUS);
CREATE INDEX IDX_BATCH_JOB_STATS_DATE ON BATCH_JOB_STATS(START_TIME);

-- ============================================================================
-- Query Examples
-- ============================================================================

-- Get stats for a specific job execution
SELECT * FROM BATCH_JOB_STATS WHERE JOB_EXECUTION_ID = 123;

-- Get aggregate stats across all partitions for a file
SELECT 
    FILE_NAME,
    SUM(TOTAL_RECORDS_READ) AS total_read,
    SUM(SUCCESSFULLY_INSERTED) AS total_success,
    SUM(ORACLE_ERROR_TABLE_COUNT) AS total_oracle_errors,
    SUM(SKIPPED_TRANSIENT_ERRORS) AS total_transient_errors,
    COUNT(*) AS partition_count,
    MIN(START_TIME) AS started_at,
    MAX(END_TIME) AS completed_at
FROM BATCH_JOB_STATS
WHERE FILE_NAME = 'transactions_100mb.txt'
GROUP BY FILE_NAME;

-- Get stats for failed jobs
SELECT * FROM BATCH_JOB_STATS 
WHERE JOB_STATUS = 'FAILED'
ORDER BY START_TIME DESC;

-- Get daily processing summary
SELECT 
    TRUNC(START_TIME) AS processing_date,
    COUNT(*) AS jobs_executed,
    SUM(SUCCESSFULLY_INSERTED) AS total_inserted,
    SUM(ORACLE_ERROR_TABLE_COUNT) AS total_errors,
    AVG(DURATION_SECONDS) AS avg_duration_sec
FROM BATCH_JOB_STATS
GROUP BY TRUNC(START_TIME)
ORDER BY processing_date DESC;
