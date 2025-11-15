package com.transaction.batch.worker.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class BatchJobStats {
    
    private Long statsId;
    private Long jobExecutionId;
    private String jobName;
    private Integer partitionNumber;
    private String fileName;
    private String bucketName;
    private Long startByte;
    private Long endByte;
    
    // Record counts
    private Long totalRecordsRead;
    private Long successfullyInserted;
    private Long oracleErrorTableCount;  // Constraint violations
    private Long skippedDueToTransientErrors;  // After retry exhaustion
    
    // Job execution details
    private String jobStatus;
    private LocalDateTime startTime;
    private LocalDateTime endTime;
    private Long durationSeconds;
    private String exitCode;
    private String exitDescription;
    
    // Additional metrics
    private Integer chunkSize;
    private Long totalChunksProcessed;
    private String failureReason;
}
