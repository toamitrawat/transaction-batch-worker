package com.transaction.batch.worker.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.explore.JobExplorer;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
@Slf4j
public class BatchJobManagementService {

    private final JobExplorer jobExplorer;
    private final JobLauncher asyncJobLauncher;
    private final Job transactionProcessingJob;

    /**
     * Restart a failed job execution
     */
    public Map<String, Object> restartJob(Long jobExecutionId) {
        try {
            // Get the failed job execution
            JobExecution failedExecution = jobExplorer.getJobExecution(jobExecutionId);
            
            if (failedExecution == null) {
                return Map.of(
                    "success", false,
                    "message", "Job execution not found: " + jobExecutionId
                );
            }

            if (!failedExecution.getStatus().isUnsuccessful()) {
                return Map.of(
                    "success", false,
                    "message", "Job is not in failed state. Current status: " + failedExecution.getStatus()
                );
            }

            // Restart with the same job parameters
            JobExecution newExecution = asyncJobLauncher.run(
                transactionProcessingJob, 
                failedExecution.getJobParameters()
            );

            log.info("Restarted job execution {} with new execution ID {}", jobExecutionId, newExecution.getId());

            return Map.of(
                "success", true,
                "message", "Job restarted successfully",
                "originalExecutionId", jobExecutionId,
                "newExecutionId", newExecution.getId(),
                "status", newExecution.getStatus().toString()
            );

        } catch (Exception e) {
            log.error("Failed to restart job {}: {}", jobExecutionId, e.getMessage(), e);
            return Map.of(
                "success", false,
                "message", "Failed to restart job: " + e.getMessage(),
                "error", e.getClass().getSimpleName()
            );
        }
    }

    /**
     * Get list of failed job executions
     */
    public Map<String, Object> getFailedJobs() {
        List<Map<String, Object>> failedJobs = jobExplorer.findRunningJobExecutions("transactionProcessingJob")
            .stream()
            .filter(je -> je.getStatus().isUnsuccessful())
            .map(je -> Map.of(
                "executionId", (Object) je.getId(),
                "status", je.getStatus().toString(),
                "startTime", je.getStartTime() != null ? je.getStartTime() : "N/A",
                "endTime", je.getEndTime() != null ? je.getEndTime() : "N/A",
                "exitCode", je.getExitStatus().getExitCode(),
                "failureExceptions", je.getAllFailureExceptions().stream()
                    .map(Throwable::getMessage)
                    .collect(Collectors.toList())
            ))
            .collect(Collectors.toList());

        return Map.of(
            "failedJobs", failedJobs,
            "count", failedJobs.size()
        );
    }
}
