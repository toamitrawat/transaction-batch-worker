package com.transaction.batch.worker.repository;

import com.transaction.batch.worker.model.BatchJobStats;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.List;

@Repository
@RequiredArgsConstructor
@Slf4j
public class BatchJobStatsRepository {

    private final JdbcTemplate jdbcTemplate;

    private static final String INSERT_STATS = 
        "INSERT INTO BATCH_JOB_STATS (" +
        "STATS_ID, JOB_EXECUTION_ID, JOB_NAME, PARTITION_NUMBER, FILE_NAME, BUCKET_NAME, " +
        "START_BYTE, END_BYTE, TOTAL_RECORDS_READ, SUCCESSFULLY_INSERTED, " +
        "ORACLE_ERROR_TABLE_COUNT, SKIPPED_TRANSIENT_ERRORS, JOB_STATUS, START_TIME, " +
        "END_TIME, DURATION_SECONDS, EXIT_CODE, EXIT_DESCRIPTION, CHUNK_SIZE, " +
        "TOTAL_CHUNKS_PROCESSED, FAILURE_REASON) " +
        "VALUES (BATCH_JOB_STATS_SEQ.NEXTVAL, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

    private static final String GET_STATS_BY_JOB_EXECUTION_ID =
        "SELECT * FROM BATCH_JOB_STATS WHERE JOB_EXECUTION_ID = ?";

    private static final String GET_STATS_BY_FILE_NAME =
        "SELECT * FROM BATCH_JOB_STATS WHERE FILE_NAME = ? ORDER BY START_TIME DESC";

    private static final String GET_ALL_STATS =
        "SELECT * FROM BATCH_JOB_STATS ORDER BY START_TIME DESC";

    private static final String GET_AGGREGATE_STATS_BY_FILE =
        "SELECT " +
        "FILE_NAME, " +
        "SUM(TOTAL_RECORDS_READ) AS total_read, " +
        "SUM(SUCCESSFULLY_INSERTED) AS total_success, " +
        "SUM(ORACLE_ERROR_TABLE_COUNT) AS total_oracle_errors, " +
        "SUM(SKIPPED_TRANSIENT_ERRORS) AS total_transient_errors, " +
        "COUNT(*) AS partition_count, " +
        "MIN(START_TIME) AS started_at, " +
        "MAX(END_TIME) AS completed_at " +
        "FROM BATCH_JOB_STATS " +
        "WHERE FILE_NAME = ? " +
        "GROUP BY FILE_NAME";

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void saveStats(BatchJobStats stats) {
        log.info("Saving batch job stats for job execution ID: {}", stats.getJobExecutionId());
        
        int rowsInserted = jdbcTemplate.update(INSERT_STATS,
            stats.getJobExecutionId(),
            stats.getJobName(),
            stats.getPartitionNumber(),
            stats.getFileName(),
            stats.getBucketName(),
            stats.getStartByte(),
            stats.getEndByte(),
            stats.getTotalRecordsRead(),
            stats.getSuccessfullyInserted(),
            stats.getOracleErrorTableCount(),
            stats.getSkippedDueToTransientErrors(),
            stats.getJobStatus(),
            stats.getStartTime() != null ? Timestamp.valueOf(stats.getStartTime()) : null,
            stats.getEndTime() != null ? Timestamp.valueOf(stats.getEndTime()) : null,
            stats.getDurationSeconds(),
            stats.getExitCode(),
            stats.getExitDescription(),
            stats.getChunkSize(),
            stats.getTotalChunksProcessed(),
            stats.getFailureReason()
        );
        
        log.info("Successfully saved stats for job execution ID: {} - Rows inserted: {}", 
            stats.getJobExecutionId(), rowsInserted);
    }

    public BatchJobStats getStatsByJobExecutionId(Long jobExecutionId) {
        List<BatchJobStats> results = jdbcTemplate.query(
            GET_STATS_BY_JOB_EXECUTION_ID, 
            new BatchJobStatsRowMapper(), 
            jobExecutionId
        );
        return results.isEmpty() ? null : results.get(0);
    }

    public List<BatchJobStats> getStatsByFileName(String fileName) {
        return jdbcTemplate.query(
            GET_STATS_BY_FILE_NAME, 
            new BatchJobStatsRowMapper(), 
            fileName
        );
    }

    public List<BatchJobStats> getAllStats() {
        return jdbcTemplate.query(GET_ALL_STATS, new BatchJobStatsRowMapper());
    }

    private static class BatchJobStatsRowMapper implements RowMapper<BatchJobStats> {
        @Override
        public BatchJobStats mapRow(ResultSet rs, int rowNum) throws SQLException {
            return BatchJobStats.builder()
                .statsId(rs.getLong("STATS_ID"))
                .jobExecutionId(rs.getLong("JOB_EXECUTION_ID"))
                .jobName(rs.getString("JOB_NAME"))
                .partitionNumber(rs.getObject("PARTITION_NUMBER") != null ? rs.getInt("PARTITION_NUMBER") : null)
                .fileName(rs.getString("FILE_NAME"))
                .bucketName(rs.getString("BUCKET_NAME"))
                .startByte(rs.getObject("START_BYTE") != null ? rs.getLong("START_BYTE") : null)
                .endByte(rs.getObject("END_BYTE") != null ? rs.getLong("END_BYTE") : null)
                .totalRecordsRead(rs.getLong("TOTAL_RECORDS_READ"))
                .successfullyInserted(rs.getLong("SUCCESSFULLY_INSERTED"))
                .oracleErrorTableCount(rs.getLong("ORACLE_ERROR_TABLE_COUNT"))
                .skippedDueToTransientErrors(rs.getLong("SKIPPED_TRANSIENT_ERRORS"))
                .jobStatus(rs.getString("JOB_STATUS"))
                .startTime(rs.getTimestamp("START_TIME") != null ? rs.getTimestamp("START_TIME").toLocalDateTime() : null)
                .endTime(rs.getTimestamp("END_TIME") != null ? rs.getTimestamp("END_TIME").toLocalDateTime() : null)
                .durationSeconds(rs.getObject("DURATION_SECONDS") != null ? rs.getLong("DURATION_SECONDS") : null)
                .exitCode(rs.getString("EXIT_CODE"))
                .exitDescription(rs.getString("EXIT_DESCRIPTION"))
                .chunkSize(rs.getObject("CHUNK_SIZE") != null ? rs.getInt("CHUNK_SIZE") : null)
                .totalChunksProcessed(rs.getObject("TOTAL_CHUNKS_PROCESSED") != null ? rs.getLong("TOTAL_CHUNKS_PROCESSED") : null)
                .failureReason(rs.getString("FAILURE_REASON"))
                .build();
        }
    }
}
