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

            // ACK only on success — Kafka will redeliver on failure
            acknowledgment.acknowledge();
            log.info("Acknowledged Kafka message for partition {}", partitionData.getPartitionNumber());

        } catch (Exception e) {
            log.error("Failed to process partition {} for file s3://{}/{}: {}",
                    partitionData.getPartitionNumber(),
                    partitionData.getBucketName(),
                    partitionData.getKey(),
                    e.getMessage(), e);
            // Rethrow — DefaultErrorHandler will retry up to retryAttempts times,
            // then publish to DLT and seek past this offset (prevents infinite redelivery).
            throw e;
        }
    }

    @KafkaListener(
        topics = "${kafka.topic.partition}.DLT",
        groupId = "${kafka.consumer.group-id}-dlt"
    )
    public void consumeDeadLetter(
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Payload(required = false) byte[] payload) {
        log.error("DEAD LETTER: partition message permanently failed after max retries. " +
                  "topic={}, partition={}, offset={}, payloadBytes={}",
                  topic, partition, offset, payload != null ? payload.length : 0);
    }
}
