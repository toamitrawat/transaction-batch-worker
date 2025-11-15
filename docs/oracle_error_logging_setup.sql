-- ============================================================================
-- Oracle DML Error Logging Setup for Transaction Batch Worker
-- ============================================================================
-- This script creates the error logging table for capturing failed inserts
-- automatically during batch processing without stopping the entire batch.
-- ============================================================================

-- Step 1: Create the error logging table
-- This creates ERR$_TRANSACTION table with all TRANSACTION columns plus error metadata
BEGIN
    DBMS_ERRLOG.CREATE_ERROR_LOG(
        dml_table_name => 'TRANSACTION',
        err_log_table_name => 'ERR$_TRANSACTION',
        err_log_table_owner => NULL,  -- Uses current schema
        err_log_table_space => NULL,  -- Uses default tablespace
        skip_unsupported => TRUE      -- Skip unsupported column types
    );
END;
/

-- Verify the error table was created
SELECT table_name FROM user_tables WHERE table_name = 'ERR$_TRANSACTION';

-- ============================================================================
-- Error Table Structure
-- ============================================================================
-- The ERR$_TRANSACTION table contains:
--   - All columns from TRANSACTION table
--   - ORA_ERR_NUMBER$    : Oracle error code (e.g., 1, 1400, 2290)
--   - ORA_ERR_MESG$      : Error message (e.g., "unique constraint violated")
--   - ORA_ERR_ROWID$     : ROWID from original table (if available)
--   - ORA_ERR_OPTYP$     : Operation type (I=Insert, U=Update, D=Delete)
--   - ORA_ERR_TAG$       : Custom tag to identify the source/batch job

-- ============================================================================
-- Usage in Application
-- ============================================================================
-- The TransactionItemWriter uses:
-- INSERT INTO TRANSACTION (...) VALUES (...)
-- LOG ERRORS INTO ERR$_TRANSACTION REJECT LIMIT UNLIMITED;
--
-- This causes failed inserts to:
--   1. Not throw exceptions
--   2. Automatically log to ERR$_TRANSACTION
--   3. Continue processing remaining records
--   4. Maintain full batch insert performance

-- ============================================================================
-- Query Failed Records
-- ============================================================================

-- View all errors
SELECT 
    TRANSACTION_ID,
    CUSTOMER_ID,
    ORA_ERR_NUMBER$ AS error_code,
    ORA_ERR_MESG$ AS error_message,
    ORA_ERR_OPTYP$ AS operation_type
FROM ERR$_TRANSACTION
ORDER BY ORA_ERR_NUMBER$ DESC;

-- Count errors by type
SELECT 
    ORA_ERR_NUMBER$ AS error_code,
    COUNT(*) AS error_count,
    MAX(ORA_ERR_MESG$) AS sample_error_message
FROM ERR$_TRANSACTION
GROUP BY ORA_ERR_NUMBER$
ORDER BY error_count DESC;

-- Find duplicate key violations (ORA-00001)
SELECT * 
FROM ERR$_TRANSACTION 
WHERE ORA_ERR_NUMBER$ = 1;

-- Find NOT NULL constraint violations (ORA-01400)
SELECT * 
FROM ERR$_TRANSACTION 
WHERE ORA_ERR_NUMBER$ = 1400;

-- Find check constraint violations (ORA-02290)
SELECT * 
FROM ERR$_TRANSACTION 
WHERE ORA_ERR_NUMBER$ = 2290;

-- ============================================================================
-- Maintenance
-- ============================================================================

-- Purge old error records (run periodically)
TRUNCATE TABLE ERR$_TRANSACTION;

-- Or delete errors older than 30 days
-- Note: Add a timestamp column to ERR$_TRANSACTION if you need time-based cleanup
-- ALTER TABLE ERR$_TRANSACTION ADD (ERROR_TIMESTAMP TIMESTAMP DEFAULT SYSTIMESTAMP);

-- Drop the error table (if needed)
-- DROP TABLE ERR$_TRANSACTION PURGE;

-- ============================================================================
-- Performance Benefits
-- ============================================================================
-- 1. No Spring Batch skip/retry overhead
-- 2. Oracle handles errors at database level (fastest)
-- 3. Full batch inserts maintained (200 records per batch)
-- 4. Failed records logged without rolling back good records
-- 5. No need for item-by-item retry logic
-- 6. Perfect for high-volume (1 crore+ records) processing
