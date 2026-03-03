package com.transaction.batch.worker.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.io.Serializable;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class PartitionData implements Serializable {
    private String bucketName;
    private String key;
    private long startByte;
    private long endByte;
    private int partitionNumber;
    private String jobExecutionId;

    /**
     * Validates that the byte range is sensible before an S3 range request is made.
     *
     * @throws IllegalArgumentException if startByte is negative or endByte <= startByte
     */
    public void validateByteRange() {
        if (startByte < 0) {
            throw new IllegalArgumentException(
                String.format("Partition %d has invalid startByte=%d (must be >= 0)", partitionNumber, startByte));
        }
        if (endByte <= startByte) {
            throw new IllegalArgumentException(
                String.format("Partition %d has invalid byte range: startByte=%d >= endByte=%d",
                    partitionNumber, startByte, endByte));
        }
    }
}
