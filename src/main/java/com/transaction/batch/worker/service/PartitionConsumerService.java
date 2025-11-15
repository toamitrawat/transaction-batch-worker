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
            batchJobService.processPartitionWithBatch(partitionData);
            
            log.info("Successfully processed partition {} for file {} using Spring Batch", 
                    partitionData.getPartitionNumber(), partitionData.getKey());
                    
        } catch (Exception e) {
            log.error("Failed to process partition {} for file s3://{}/{}: {}", 
                    partitionData.getPartitionNumber(),
                    partitionData.getBucketName(),
                    partitionData.getKey(),
                    e.getMessage(), e);
            
            // For data-related failures (not infrastructure), acknowledge anyway
            // Oracle error table will have the bad records
            // The job failure is logged for manual intervention
            log.error("Acknowledging failed partition {} to prevent infinite retries. " +
                     "Check ERR$_TRANSACTION table for rejected records and batch logs for job failure details.",
                     partitionData.getPartitionNumber());
        } finally {
            // Always acknowledge to prevent blocking the consumer
            // Bad records are in Oracle error table
            // Failed jobs can be manually investigated and restarted if needed
            acknowledgment.acknowledge();
            log.info("Acknowledged Kafka message for partition {}", partitionData.getPartitionNumber());
        }
    }
}