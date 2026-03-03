package com.transaction.batch.worker.config;

import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

import java.time.Duration;

@Configuration
@Slf4j
public class AwsConfig {

    @Value("${aws.region}")
    private String region;

    private S3Client s3Client;

    @Bean
    public S3Client s3Client() {
        s3Client = S3Client.builder()
                .region(Region.of(region))
                .credentialsProvider(DefaultCredentialsProvider.create())
                .overrideConfiguration(ClientOverrideConfiguration.builder()
                        .apiCallTimeout(Duration.ofMinutes(25))
                        .apiCallAttemptTimeout(Duration.ofMinutes(5))
                        .build())
                .build();
        return s3Client;
    }

    @PreDestroy
    public void closeS3Client() {
        if (s3Client != null) {
            log.info("Closing S3Client on application shutdown");
            s3Client.close();
        }
    }
}
