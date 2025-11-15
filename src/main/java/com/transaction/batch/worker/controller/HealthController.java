package com.transaction.batch.worker.controller;

import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.Map;

@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
public class HealthController {

    @GetMapping("/health")
    public Map<String, Object> health() {
        return Map.of(
                "status", "UP",
                "timestamp", LocalDateTime.now(),
                "service", "transaction-batch-worker"
        );
    }

    @GetMapping("/info")
    public Map<String, Object> info() {
        return Map.of(
                "application", "Transaction Batch Worker",
                "version", "1.0.0",
                "description", "Worker application for processing transaction partitions from Kafka"
        );
    }
}
