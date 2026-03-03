package com.transaction.batch.worker.controller;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.Map;

@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
@Slf4j
public class HealthController {

    private final JdbcTemplate jdbcTemplate;

    @GetMapping("/health")
    public ResponseEntity<Map<String, Object>> health() {
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("timestamp", LocalDateTime.now());
        response.put("service", "transaction-batch-worker");

        try {
            jdbcTemplate.queryForObject("SELECT 1 FROM DUAL", Integer.class);
            response.put("status", "UP");
            response.put("db", "ok");
            return ResponseEntity.ok(response);
        } catch (Exception e) {
            log.error("Database health check failed: {}", e.getMessage());
            response.put("status", "DOWN");
            response.put("db", "unreachable");
            return ResponseEntity.status(503).body(response);
        }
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
