package com.transaction.batch.worker.service;

import com.transaction.batch.worker.model.BatchJobStats;
import com.transaction.batch.worker.repository.BatchJobStatsRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
@RequiredArgsConstructor
@Slf4j
public class BatchJobStatsService {

    private final BatchJobStatsRepository statsRepository;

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
        
        double successRate = totalRead > 0 ? (totalInserted * 100.0 / totalRead) : 0.0;

        return FileStatsResponse.builder()
            .fileName(fileName)
            .partitionCount(statsList.size())
            .totalRecordsRead(totalRead)
            .successfullyInserted(totalInserted)
            .oracleErrorTableCount(totalOracleErrors)
            .skippedDueToTransientErrors(totalTransientErrors)
            .successRate(successRate)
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
        private int partitionCount;
        private long totalRecordsRead;
        private long successfullyInserted;
        private long oracleErrorTableCount;
        private long skippedDueToTransientErrors;
        private double successRate;
        private List<BatchJobStats> partitions;
    }
}
