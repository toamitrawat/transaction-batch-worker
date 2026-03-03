package com.transaction.batch.worker.service;

import com.transaction.batch.worker.model.BatchJobStats;
import com.transaction.batch.worker.repository.BatchJobStatsRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.explore.JobExplorer;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
@RequiredArgsConstructor
@Slf4j
public class BatchJobStatsService {

    private static final String JOB_NAME = "transactionProcessingJob";

    private final BatchJobStatsRepository statsRepository;
    private final JobExplorer jobExplorer;

    /**
     * Get statistics for a specific job execution
     */
    public BatchJobStats getStatsByJobExecutionId(Long jobExecutionId) {
        log.info("Retrieving stats for job execution ID: {}", jobExecutionId);
        return statsRepository.getStatsByJobExecutionId(jobExecutionId);
    }

    /**
     * Get statistics for all partitions of a file with aggregated summary
     */
    public FileStatsResponse getStatsByFileName(String fileName) {
        log.info("Retrieving stats for file: {}", fileName);
        List<BatchJobStats> statsList = statsRepository.getStatsByFileName(fileName);
        
        if (statsList.isEmpty()) {
            return null;
        }

        // Aggregate stats across all partitions
        long totalRead = statsList.stream().mapToLong(BatchJobStats::getTotalRecordsRead).sum();
        long totalInserted = statsList.stream().mapToLong(BatchJobStats::getSuccessfullyInserted).sum();
        long totalOracleErrors = statsList.stream().mapToLong(BatchJobStats::getOracleErrorTableCount).sum();
        long totalTransientErrors = statsList.stream().mapToLong(BatchJobStats::getSkippedDueToTransientErrors).sum();
        long totalFailed = totalOracleErrors + totalTransientErrors;

        int completedPartitions = (int) statsList.stream()
                .filter(s -> "COMPLETED".equals(s.getJobStatus()))
                .count();
        int failedPartitions = statsList.size() - completedPartitions;

        int runningPartitions = (int) jobExplorer.findRunningJobExecutions(JOB_NAME)
                .stream()
                .filter(je -> fileName.equals(je.getJobParameters().getString("fileName")))
                .count();

        String overallStatus;
        if      (runningPartitions > 0)    overallStatus = "IN_PROGRESS";
        else if (failedPartitions == 0)    overallStatus = "COMPLETED";
        else if (completedPartitions == 0) overallStatus = "FAILED";
        else                               overallStatus = "PARTIAL_FAILURE";

        double successRate = totalRead > 0 ? (totalInserted * 100.0 / totalRead) : 0.0;
        double failureRate = totalRead > 0 ? (totalFailed  * 100.0 / totalRead) : 0.0;

        return FileStatsResponse.builder()
            .fileName(fileName)
            .overallStatus(overallStatus)
            .partitionCount(statsList.size())
            .completedPartitions(completedPartitions)
            .failedPartitions(failedPartitions)
            .runningPartitions(runningPartitions)
            .totalRecordsRead(totalRead)
            .successfullyInserted(totalInserted)
            .totalFailed(totalFailed)
            .oracleErrorTableCount(totalOracleErrors)
            .skippedDueToTransientErrors(totalTransientErrors)
            .successRate(successRate)
            .failureRate(failureRate)
            .partitions(statsList)
            .build();
    }

    /**
     * Get all batch job statistics
     */
    public List<BatchJobStats> getAllStats() {
        log.info("Retrieving all batch job stats");
        return statsRepository.getAllStats();
    }

    /**
     * Response object for file statistics with aggregated summary
     */
    @lombok.Data
    @lombok.Builder
    public static class FileStatsResponse {
        private String fileName;
        private String overallStatus;
        private int partitionCount;
        private int completedPartitions;
        private int failedPartitions;
        private int runningPartitions;
        private long totalRecordsRead;
        private long successfullyInserted;
        private long totalFailed;
        private long oracleErrorTableCount;
        private long skippedDueToTransientErrors;
        private double successRate;
        private double failureRate;
        private List<BatchJobStats> partitions;
    }
}
