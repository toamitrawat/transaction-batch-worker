package com.transaction.batch.worker.service;

import com.transaction.batch.worker.model.PartitionData;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class PartitionConsumerService {

    private final BatchJobService batchJobService;

    @KafkaListener(topics = "${kafka.topic.partition}", groupId = "${kafka.consumer.group-id}")
    public void consumePartition(
            @Payload PartitionData partitionData,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {
        
        try {
            log.info("Received partition data: partition={}, bytes={}-{}, file=s3://{}/{}", 
                    partitionData.getPartitionNumber(),
                    partitionData.getStartByte(),
                    partitionData.getEndByte(),
                    partitionData.getBucketName(),
                    partitionData.getKey());

            // Process the partition data using Spring Batch
            // This will BLOCK until the batch job completes
            batchJobService.processPartitionWithBatch(partitionData);
            
            log.info("Successfully processed partition {} for file {} using Spring Batch", 
                    partitionData.getPartitionNumber(), partitionData.getKey());
            
            // Acknowledge ONLY after successful completion
            acknowledgment.acknowledge();
            log.info("Acknowledged Kafka message for partition {} after successful job completion", 
                    partitionData.getPartitionNumber());
                    
        } catch (Exception e) {
            log.error("Failed to process partition {} for file s3://{}/{}: {}", 
                    partitionData.getPartitionNumber(),
                    partitionData.getBucketName(),
                    partitionData.getKey(),
                    e.getMessage(), e);
            
            // DO NOT acknowledge - let Kafka retry
            log.error("NOT acknowledging failed partition {}. Kafka will redeliver this message.",
                     partitionData.getPartitionNumber());
            
            // Re-throw to prevent acknowledgment
            throw new RuntimeException("Batch job failed for partition " + partitionData.getPartitionNumber(), e);
        }
    }
}