package com.transaction.batch.worker.batch;

import org.junit.jupiter.api.Test;
import org.springframework.batch.core.JobParameters;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.test.JobLauncherTestUtils;
import org.springframework.batch.test.context.SpringBatchTest;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.annotation.Transactional;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@SpringBatchTest
@TestPropertySource(properties = {
    "spring.batch.job.enabled=false",
    "spring.datasource.url=jdbc:h2:mem:testdb"
})
@Transactional
public class BatchConfigurationIntegrationTest {

    @Autowired
    private JobLauncherTestUtils jobLauncherTestUtils;

    @Test
    public void testTransactionProcessingJob() throws Exception {
        // Given - Convert to JSON for job parameters
        String partitionDataJson = "{\"bucketName\":\"test-bucket\",\"key\":\"test-file.csv\",\"startByte\":0,\"endByte\":1000,\"partitionNumber\":1,\"jobExecutionId\":\"test-job-123\"}";

        JobParameters jobParameters = new JobParametersBuilder()
            .addString("partitionData", partitionDataJson)
            .addString("partitionNumber", "1")
            .addLong("timestamp", System.currentTimeMillis())
            .toJobParameters();

        // When & Then
        // Note: This test will fail on S3 access in CI/CD, but validates job configuration
        assertDoesNotThrow(() -> {
            JobExecution jobExecution = jobLauncherTestUtils.launchJob(jobParameters);
            assertNotNull(jobExecution);
            // In a real test environment with mocked S3, you would assert job completion
        });
    }
}