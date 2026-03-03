package com.transaction.batch.worker.controller;

import com.transaction.batch.worker.service.BatchJobManagementService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/api/jobs")
@RequiredArgsConstructor
@Slf4j
public class BatchJobManagementController {

    private final BatchJobManagementService jobManagementService;

    /**
     * Restart a failed job by its execution ID
     * 
     * @param jobExecutionId The ID of the failed job execution
     * @return Status of the restart operation
     */
    @PostMapping("/restart/{jobExecutionId}")
    public ResponseEntity<Map<String, Object>> restartJob(@PathVariable Long jobExecutionId) {
        log.info("POST /api/jobs/restart/{} - Restarting job", jobExecutionId);
        return ResponseEntity.ok(jobManagementService.restartJob(jobExecutionId));
    }

    /**
     * Get currently running jobs
     *
     * @return Count and details of running job executions
     */
    @GetMapping("/running")
    public ResponseEntity<Map<String, Object>> getRunningJobs() {
        log.info("GET /api/jobs/running - Retrieving running jobs");
        return ResponseEntity.ok(jobManagementService.getRunningJobs());
    }

    /**
     * Get list of failed jobs
     *
     * @return List of failed job executions
     */
    @GetMapping("/failed")
    public ResponseEntity<Map<String, Object>> getFailedJobs() {
        log.info("GET /api/jobs/failed - Retrieving failed jobs");
        return ResponseEntity.ok(jobManagementService.getFailedJobs());
    }
}
