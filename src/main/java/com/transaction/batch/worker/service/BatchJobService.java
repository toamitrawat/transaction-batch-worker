package com.transaction.batch.worker.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.transaction.batch.worker.model.PartitionData;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.ExitStatus;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobParameters;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.repository.JobInstanceAlreadyCompleteException;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

@Service
@RequiredArgsConstructor
@Slf4j
public class BatchJobService {

    private final JobLauncher syncJobLauncher;
    private final Job transactionProcessingJob;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public void processPartitionWithBatch(PartitionData partitionData) {
        try {
            log.info("Starting batch job for partition {}", partitionData.getPartitionNumber());

            // Convert PartitionData to JSON for job parameters
            String partitionDataJson = objectMapper.writeValueAsString(partitionData);

            // Use a deterministic hash of the partition's physical identity so Spring Batch
            // can detect re-deliveries of already-completed partitions (idempotency key).
            String uniqueJobId = buildIdempotencyKey(partitionData);

            JobParameters jobParameters = new JobParametersBuilder()
                    .addString("partitionData", partitionDataJson)
                    .addString("uniqueJobId", uniqueJobId)
                    .addString("partitionNumber", String.valueOf(partitionData.getPartitionNumber()))
                    .addString("bucketName", partitionData.getBucketName())
                    .addString("key", partitionData.getKey())
                    .addString("jobExecutionId", partitionData.getJobExecutionId())
                    .toJobParameters();

            // syncJobLauncher blocks the Kafka listener thread until the job reaches a
            // terminal state. The caller (PartitionConsumerService) ACKs the Kafka offset
            // only after this method returns successfully, so a failed job will never be
            // silently lost — it will rethrow and trigger DLT handling.
            JobExecution jobExecution = syncJobLauncher.run(transactionProcessingJob, jobParameters);

            if (!ExitStatus.COMPLETED.getExitCode().equals(jobExecution.getExitStatus().getExitCode())) {
                throw new RuntimeException(
                        "Batch job for partition " + partitionData.getPartitionNumber() +
                        " finished with non-COMPLETED status: " + jobExecution.getExitStatus());
            }

            log.info("Batch job completed successfully for partition {} (executionId={})",
                    partitionData.getPartitionNumber(), jobExecution.getId());

        } catch (JobInstanceAlreadyCompleteException e) {
            log.info("Partition {}/{} bytes {}-{} was already processed successfully. " +
                     "Skipping redelivered Kafka message.",
                     partitionData.getKey(), partitionData.getPartitionNumber(),
                     partitionData.getStartByte(), partitionData.getEndByte());
            // Return normally so PartitionConsumerService proceeds to ACK the message.
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize partition data: {}", e.getMessage(), e);
            throw new RuntimeException("Failed to serialize partition data", e);
        } catch (Exception e) {
            log.error("Batch job execution failed for partition {}: {}",
                    partitionData.getPartitionNumber(), e.getMessage(), e);
            throw new RuntimeException("Batch job execution failed", e);
        }
    }

    private String buildIdempotencyKey(PartitionData partitionData) {
        String raw = partitionData.getBucketName() + "|" +
                     partitionData.getKey()        + "|" +
                     partitionData.getStartByte()  + "|" +
                     partitionData.getEndByte();
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(raw.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            // SHA-256 is guaranteed present in all JVMs (JCA spec requirement)
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }
}
