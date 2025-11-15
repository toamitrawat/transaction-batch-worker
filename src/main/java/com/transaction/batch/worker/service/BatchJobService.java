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
            
            log.info("Batch job launched for partition {} with execution ID: {} - Message will be acknowledged immediately", 
                    partitionData.getPartitionNumber(), 
                    executionId);
            
            // NOTE: Not waiting for job completion - enabling parallel processing
            // Job status can be monitored via BATCH_JOB_EXECUTION table or REST API
            // If job fails, it won't be automatically retried by Kafka

        } catch (JsonProcessingException e) {
            log.error("Failed to serialize partition data: {}", e.getMessage(), e);
            throw new RuntimeException("Failed to serialize partition data", e);
        } catch (Exception e) {
            log.error("Batch job execution failed for partition {}: {}", 
                    partitionData.getPartitionNumber(), e.getMessage(), e);
            throw new RuntimeException("Batch job execution failed", e);
        }
    }
}