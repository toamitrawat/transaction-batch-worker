package com.transaction.batch.worker.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobInstance;
import org.springframework.batch.core.JobParameters;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.explore.JobExplorer;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
@Slf4j
public class BatchJobManagementService {

    private static final String JOB_NAME = "transactionProcessingJob";

    private final JobExplorer jobExplorer;
    private final JobLauncher asyncJobLauncher;
    private final Job transactionProcessingJob;

    /**
     * Restart a failed job execution
     */
    public Map<String, Object> restartJob(Long jobExecutionId) {
        try {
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

            // Add a new run.id so Spring Batch treats this as a fresh instance,
            // not a duplicate of the original failed execution.
            JobParameters restartParams = new JobParametersBuilder(failedExecution.getJobParameters())
                    .addLong("run.id", System.currentTimeMillis())
                    .toJobParameters();

            JobExecution newExecution = asyncJobLauncher.run(transactionProcessingJob, restartParams);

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
     * Get currently running job executions
     */
    public Map<String, Object> getRunningJobs() {
        Set<JobExecution> running = jobExplorer.findRunningJobExecutions(JOB_NAME);
        List<Map<String, Object>> jobs = running.stream()
            .map(je -> {
                long elapsedSeconds = je.getStartTime() != null
                    ? Duration.between(je.getStartTime(), LocalDateTime.now()).getSeconds()
                    : 0L;
                return Map.<String, Object>of(
                    "jobExecutionId", je.getId(),
                    "fileName",       Optional.ofNullable(je.getJobParameters().getString("fileName")).orElse("unknown"),
                    "startTime",      je.getStartTime() != null ? je.getStartTime().toString() : "N/A",
                    "elapsedSeconds", elapsedSeconds,
                    "status",         je.getStatus().toString()
                );
            })
            .collect(Collectors.toList());
        return Map.of(
            "runningJobCount", jobs.size(),
            "runningJobs",     jobs
        );
    }

    /**
     * Get list of failed job executions
     */
    public Map<String, Object> getFailedJobs() {
        List<Map<String, Object>> failedJobs = new ArrayList<>();

        // Walk recent job instances and collect executions in FAILED or STOPPED state
        int start = 0;
        int pageSize = 50;
        List<JobInstance> instances;

        do {
            instances = jobExplorer.findJobInstancesByJobName(JOB_NAME, start, pageSize);
            for (JobInstance instance : instances) {
                jobExplorer.getJobExecutions(instance).stream()
                        .filter(je -> je.getStatus() == BatchStatus.FAILED
                                   || je.getStatus() == BatchStatus.STOPPED)
                        .forEach(je -> failedJobs.add(Map.of(
                            "executionId", (Object) je.getId(),
                            "status", je.getStatus().toString(),
                            "startTime", je.getStartTime() != null ? je.getStartTime() : "N/A",
                            "endTime", je.getEndTime() != null ? je.getEndTime() : "N/A",
                            "exitCode", je.getExitStatus().getExitCode(),
                            "failureExceptions", je.getAllFailureExceptions().stream()
                                    .map(Throwable::getMessage)
                                    .collect(Collectors.toList())
                        )));
            }
            start += pageSize;
        } while (instances.size() == pageSize);

        return Map.of(
            "failedJobs", failedJobs,
            "count", failedJobs.size()
        );
    }
}
