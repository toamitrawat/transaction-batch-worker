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
import java.util.concurrent.ConcurrentHashMap;

@Component
@RequiredArgsConstructor
@Slf4j
public class BatchJobStatsListener implements JobExecutionListener {

    private final BatchJobStatsRepository statsRepository;
    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    // Per-job snapshot of the Oracle error table count BEFORE the job ran.
    // ConcurrentHashMap because multiple jobs can run in parallel.
    private final ConcurrentHashMap<Long, Long> preJobErrorCounts = new ConcurrentHashMap<>();

    @Override
    public void beforeJob(JobExecution jobExecution) {
        log.info("Job {} starting with execution ID: {}",
            jobExecution.getJobInstance().getJobName(),
            jobExecution.getId());

        // Capture the current error-table row count so afterJob() can compute a delta.
        long beforeCount = queryOracleErrorTableCount();
        preJobErrorCounts.put(jobExecution.getId(), beforeCount);
    }

    @Override
    public void afterJob(JobExecution jobExecution) {
        log.info("Job {} completed with status: {}",
            jobExecution.getJobInstance().getJobName(),
            jobExecution.getStatus());

        try {
            // Extract partition data from job parameters
            String partitionDataJson = jobExecution.getJobParameters().getString("partitionData");
            PartitionData partitionData = null;
            if (partitionDataJson != null) {
                try {
                    partitionData = objectMapper.readValue(partitionDataJson, PartitionData.class);
                } catch (Exception e) {
                    log.warn("Could not parse partitionData JSON for execution {}: {}", jobExecution.getId(), e.getMessage());
                }
            }
            if (partitionData == null) {
                log.warn("No partitionData available for execution {} — stats will use defaults", jobExecution.getId());
            }

            // Get step execution metrics using safe access (fix #9)
            StepExecution stepExecution = jobExecution.getStepExecutions().stream()
                    .findFirst()
                    .orElse(null);

            long readCount = 0;
            long writeCount = 0;
            long skipCount = 0;
            long commitCount = 0;

            if (stepExecution != null) {
                readCount = stepExecution.getReadCount();
                writeCount = stepExecution.getWriteCount();
                skipCount = stepExecution.getSkipCount();
                commitCount = stepExecution.getCommitCount();
            } else {
                log.warn("No step execution found for job execution {}", jobExecution.getId());
            }

            // Per-job Oracle error count: delta between after and before counts (fix #3)
            long beforeCount = preJobErrorCounts.remove(jobExecution.getId());
            long afterCount = queryOracleErrorTableCount();
            long oracleErrorCount = Math.max(0, afterCount - beforeCount);

            // Calculate duration
            LocalDateTime startTime = jobExecution.getStartTime();
            LocalDateTime endTime = jobExecution.getEndTime();
            Long durationSeconds = (startTime != null && endTime != null)
                ? Duration.between(startTime, endTime).getSeconds()
                : null;

            // Build stats object (fix #17: safe null checks for partitionData)
            BatchJobStats stats = BatchJobStats.builder()
                .jobExecutionId(jobExecution.getId())
                .jobName(jobExecution.getJobInstance().getJobName())
                .partitionNumber(partitionData != null ? partitionData.getPartitionNumber() : null)
                .fileName(partitionData != null ? partitionData.getKey() : "UNKNOWN")
                .bucketName(partitionData != null ? partitionData.getBucketName() : "UNKNOWN")
                .startByte(partitionData != null ? partitionData.getStartByte() : 0L)
                .endByte(partitionData != null ? partitionData.getEndByte() : 0L)
                .totalRecordsRead(readCount)
                .successfullyInserted(writeCount)
                .oracleErrorTableCount(oracleErrorCount)
                .skippedDueToTransientErrors(skipCount)
                .jobStatus(jobExecution.getStatus().toString())
                .startTime(startTime)
                .endTime(endTime)
                .durationSeconds(durationSeconds)
                .exitCode(jobExecution.getExitStatus().getExitCode())
                .exitDescription(jobExecution.getExitStatus().getExitDescription())
                .chunkSize(200)
                .totalChunksProcessed(commitCount)
                .failureReason(getFailureReason(jobExecution))
                .build();

            statsRepository.saveStats(stats);

            log.info("Saved batch job stats: Read={}, Inserted={}, OracleErrors={}, TransientSkips={}",
                readCount, writeCount, oracleErrorCount, skipCount);

        } catch (Exception e) {
            log.error("Failed to save batch job stats for execution ID {}: {}",
                jobExecution.getId(), e.getMessage(), e);
        }
    }

    private long queryOracleErrorTableCount() {
        try {
            Long count = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM ERR$_TRANSACTION", Long.class);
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
