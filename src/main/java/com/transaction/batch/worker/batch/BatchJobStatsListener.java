package com.transaction.batch.worker.batch;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.transaction.batch.worker.model.BatchJobStats;
import com.transaction.batch.worker.model.PartitionData;
import com.transaction.batch.worker.repository.BatchJobStatsRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobExecutionListener;
import org.springframework.batch.core.StepExecution;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneId;

@Component
@RequiredArgsConstructor
@Slf4j
public class BatchJobStatsListener implements JobExecutionListener {

    private final BatchJobStatsRepository statsRepository;
    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public void beforeJob(JobExecution jobExecution) {
        log.info("Job {} starting with execution ID: {}", 
            jobExecution.getJobInstance().getJobName(), 
            jobExecution.getId());
    }

    @Override
    public void afterJob(JobExecution jobExecution) {
        log.info("Job {} completed with status: {}", 
            jobExecution.getJobInstance().getJobName(), 
            jobExecution.getStatus());

        try {
            // Extract partition data from job parameters
            String partitionDataJson = jobExecution.getJobParameters().getString("partitionData");
            PartitionData partitionData = partitionDataJson != null 
                ? objectMapper.readValue(partitionDataJson, PartitionData.class) 
                : null;

            // Get step execution metrics
            StepExecution stepExecution = jobExecution.getStepExecutions().iterator().next();
            
            long readCount = stepExecution.getReadCount();
            long writeCount = stepExecution.getWriteCount();
            long skipCount = stepExecution.getSkipCount();
            long commitCount = stepExecution.getCommitCount();

            // Calculate Oracle error table count (records that failed constraint validation)
            // Total read - write count - skip count = Oracle error table count
            long oracleErrorCount = getOracleErrorCount(jobExecution.getId());

            // Calculate duration
            LocalDateTime startTime = jobExecution.getStartTime() != null 
                ? jobExecution.getStartTime()
                : null;
            LocalDateTime endTime = jobExecution.getEndTime() != null
                ? jobExecution.getEndTime()
                : null;
            
            Long durationSeconds = (startTime != null && endTime != null)
                ? Duration.between(startTime, endTime).getSeconds()
                : null;

            // Build stats object
            BatchJobStats stats = BatchJobStats.builder()
                .jobExecutionId(jobExecution.getId())
                .jobName(jobExecution.getJobInstance().getJobName())
                .partitionNumber(partitionData != null ? partitionData.getPartitionNumber() : null)
                .fileName(partitionData != null ? partitionData.getKey() : null)
                .bucketName(partitionData != null ? partitionData.getBucketName() : null)
                .startByte(partitionData != null ? partitionData.getStartByte() : null)
                .endByte(partitionData != null ? partitionData.getEndByte() : null)
                .totalRecordsRead(readCount)
                .successfullyInserted(writeCount)
                .oracleErrorTableCount(oracleErrorCount)
                .skippedDueToTransientErrors((long) skipCount)
                .jobStatus(jobExecution.getStatus().toString())
                .startTime(startTime)
                .endTime(endTime)
                .durationSeconds(durationSeconds)
                .exitCode(jobExecution.getExitStatus().getExitCode())
                .exitDescription(jobExecution.getExitStatus().getExitDescription())
                .chunkSize(200) // From configuration
                .totalChunksProcessed((long) commitCount)
                .failureReason(getFailureReason(jobExecution))
                .build();

            // Save stats to database
            statsRepository.saveStats(stats);

            log.info("Saved batch job stats: Read={}, Inserted={}, OracleErrors={}, TransientSkips={}", 
                readCount, writeCount, oracleErrorCount, skipCount);

        } catch (Exception e) {
            log.error("Failed to save batch job stats for execution ID {}: {}", 
                jobExecution.getId(), e.getMessage(), e);
        }
    }

    private long getOracleErrorCount(Long jobExecutionId) {
        try {
            // Query ERR$_TRANSACTION table for errors related to this job
            // Note: You might need to add a tag column to track job execution ID
            String query = "SELECT COUNT(*) FROM ERR$_TRANSACTION";
            Long count = jdbcTemplate.queryForObject(query, Long.class);
            return count != null ? count : 0L;
        } catch (Exception e) {
            log.warn("Could not query Oracle error table: {}", e.getMessage());
            return 0L;
        }
    }

    private String getFailureReason(JobExecution jobExecution) {
        if (jobExecution.getStatus().isUnsuccessful()) {
            return jobExecution.getAllFailureExceptions().stream()
                .map(Throwable::getMessage)
                .findFirst()
                .orElse("Unknown failure reason");
        }
        return null;
    }
}
