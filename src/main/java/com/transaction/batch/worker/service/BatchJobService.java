package com.transaction.batch.worker.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.transaction.batch.worker.model.PartitionData;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobParameters;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class BatchJobService {

    private final JobLauncher asyncJobLauncher;
    private final Job transactionProcessingJob;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final org.springframework.batch.core.explore.JobExplorer jobExplorer;
    
    // Lock to prevent simultaneous job launches that cause ORA-08177
    // NOTE: This synchronized lock only works within a single JVM instance.
    // In a multi-instance deployment, ORA-08177 errors can still occur when
    // different instances try to launch jobs simultaneously.
    // The READ_COMMITTED isolation level and unique job IDs minimize this risk,
    // but for complete safety in high-concurrency scenarios, consider:
    // 1. Database-level pessimistic locking (SELECT FOR UPDATE)
    // 2. Distributed lock (Redis, Zookeeper, etc.)
    // 3. Accept occasional retries (Kafka will redelivery on failure)
    private final Object jobLaunchLock = new Object();

    public void processPartitionWithBatch(PartitionData partitionData) {
        try {
            log.info("Starting batch job for partition {}", partitionData.getPartitionNumber());

            // Convert PartitionData to JSON for job parameters
            String partitionDataJson = objectMapper.writeValueAsString(partitionData);

            // Build job parameters - use jobExecutionId + partition for uniqueness
            // This ensures each partition of each job is unique, even if multiple messages arrive simultaneously
            String uniqueJobId = partitionData.getJobExecutionId() + "-partition-" + partitionData.getPartitionNumber();
            
            JobParameters jobParameters = new JobParametersBuilder()
                    .addString("partitionData", partitionDataJson)
                    .addString("uniqueJobId", uniqueJobId) // Unique identifier per partition
                    .addString("partitionNumber", String.valueOf(partitionData.getPartitionNumber()))
                    .addString("bucketName", partitionData.getBucketName())
                    .addString("key", partitionData.getKey())
                    .addString("jobExecutionId", partitionData.getJobExecutionId())
                    .addLong("timestamp", System.currentTimeMillis()) // For uniqueness
                    .toJobParameters();

            // Synchronize job launch to prevent ORA-08177 errors when multiple jobs 
            // try to INSERT into BATCH_JOB_INSTANCE/BATCH_JOB_EXECUTION simultaneously
            JobExecution jobExecution;
            synchronized (jobLaunchLock) {
                jobExecution = asyncJobLauncher.run(transactionProcessingJob, jobParameters);
                // Add small delay to ensure database transaction completes
                Thread.sleep(50);
            }
            
            Long executionId = jobExecution.getId();
            
            log.info("Batch job launched for partition {} with execution ID: {}", 
                    partitionData.getPartitionNumber(), 
                    executionId);
            
            // Wait for job completion before returning
            // This ensures message is only acknowledged after job finishes
            waitForJobCompletion(executionId, partitionData.getPartitionNumber());
            
            log.info("Batch job completed for partition {} with execution ID: {}", 
                    partitionData.getPartitionNumber(), 
                    executionId);

        } catch (JsonProcessingException e) {
            log.error("Failed to serialize partition data: {}", e.getMessage(), e);
            throw new RuntimeException("Failed to serialize partition data", e);
        } catch (Exception e) {
            log.error("Batch job execution failed for partition {}: {}", 
                    partitionData.getPartitionNumber(), e.getMessage(), e);
            throw new RuntimeException("Batch job execution failed", e);
        }
    }
    
    /**
     * Waits for the batch job to complete by polling the job execution status.
     * This method blocks until the job finishes (COMPLETED, FAILED, or STOPPED).
     * 
     * @param executionId The job execution ID to monitor
     * @param partitionNumber The partition number for logging
     * @throws RuntimeException if job fails or encounters an error
     */
    private void waitForJobCompletion(Long executionId, int partitionNumber) {
        try {
            while (true) {
                JobExecution execution = jobExplorer.getJobExecution(executionId);
                
                if (execution == null) {
                    throw new RuntimeException("Job execution not found: " + executionId);
                }
                
                org.springframework.batch.core.BatchStatus status = execution.getStatus();
                
                if (status.isUnsuccessful()) {
                    log.error("Batch job FAILED for partition {} with execution ID: {}. Exit code: {}, Message: {}",
                            partitionNumber, executionId, 
                            execution.getExitStatus().getExitCode(),
                            execution.getExitStatus().getExitDescription());
                    throw new RuntimeException("Batch job failed: " + execution.getExitStatus().getExitDescription());
                }
                
                if (status == org.springframework.batch.core.BatchStatus.COMPLETED) {
                    log.info("Batch job COMPLETED for partition {} - Read: {}, Written: {}, Skipped: {}",
                            partitionNumber,
                            execution.getStepExecutions().stream().mapToLong(s -> s.getReadCount()).sum(),
                            execution.getStepExecutions().stream().mapToLong(s -> s.getWriteCount()).sum(),
                            execution.getStepExecutions().stream().mapToLong(s -> s.getSkipCount()).sum());
                    return; // Job completed successfully
                }
                
                // Job still running, wait before checking again
                log.debug("Batch job still running for partition {} (status: {}), waiting...", 
                        partitionNumber, status);
                Thread.sleep(2000); // Check every 2 seconds
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Job monitoring interrupted for partition " + partitionNumber, e);
        }
    }
}