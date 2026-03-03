package com.transaction.batch.worker.controller;

import com.transaction.batch.worker.model.BatchJobStats;
import com.transaction.batch.worker.service.BatchJobStatsService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/stats")
@RequiredArgsConstructor
@Slf4j
public class BatchJobStatsController {

    private final BatchJobStatsService statsService;

    /**
     * Get batch job statistics by job execution ID
     * 
     * @param jobExecutionId The job execution ID
     * @return Statistics for the specific job
     */
    @GetMapping("/{jobExecutionId}")
    public ResponseEntity<Map<String, Object>> getStatsByJobExecutionId(@PathVariable Long jobExecutionId) {
        log.info("GET /api/stats/{} - Retrieving stats for job execution", jobExecutionId);
        
        BatchJobStats stats = statsService.getStatsByJobExecutionId(jobExecutionId);
        
        if (stats == null) {
            return ResponseEntity.notFound().build();
        }
        
        return ResponseEntity.ok(Map.of(
            "success", true,
            "stats", stats
        ));
    }

    /**
     * Get aggregated statistics for all partitions of a file
     * 
     * @param fileName The S3 file name
     * @return Aggregated statistics across all partitions
     */
    @GetMapping("/file/{fileName}")
    public ResponseEntity<Map<String, Object>> getStatsByFileName(@PathVariable String fileName) {
        log.info("GET /api/stats/file/{} - Retrieving aggregated stats", fileName);
        
        BatchJobStatsService.FileStatsResponse response = statsService.getStatsByFileName(fileName);
        
        if (response == null) {
            return ResponseEntity.notFound().build();
        }
        
        return ResponseEntity.ok(Map.of(
            "success",             true,
            "fileName",            response.getFileName(),
            "overallStatus",       response.getOverallStatus(),
            "partitionCount",      response.getPartitionCount(),
            "completedPartitions", response.getCompletedPartitions(),
            "failedPartitions",    response.getFailedPartitions(),
            "runningPartitions",   response.getRunningPartitions(),
            "summary", Map.of(
                "totalRecordsRead",            response.getTotalRecordsRead(),
                "successfullyInserted",        response.getSuccessfullyInserted(),
                "totalFailed",                 response.getTotalFailed(),
                "oracleErrorTableCount",       response.getOracleErrorTableCount(),
                "skippedDueToTransientErrors", response.getSkippedDueToTransientErrors(),
                "successRate",                 response.getSuccessRate(),
                "failureRate",                 response.getFailureRate()
            ),
            "partitions", response.getPartitions()
        ));
    }

    /**
     * Get all batch job statistics
     * 
     * @return List of all batch job statistics
     */
    @GetMapping
    public ResponseEntity<Map<String, Object>> getAllStats() {
        log.info("GET /api/stats - Retrieving all stats");
        
        List<BatchJobStats> statsList = statsService.getAllStats();
        
        return ResponseEntity.ok(Map.of(
            "success", true,
            "count", statsList.size(),
            "stats", statsList
        ));
    }
}
