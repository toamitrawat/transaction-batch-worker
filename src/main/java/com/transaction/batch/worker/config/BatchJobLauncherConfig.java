package com.transaction.batch.worker.config;

import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.batch.core.launch.support.TaskExecutorJobLauncher;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.SyncTaskExecutor;

@Configuration
public class BatchJobLauncherConfig {

    /**
     * Synchronous job launcher — run() blocks the calling thread until the job
     * reaches a terminal state (COMPLETED or FAILED).
     *
     * The Kafka listener thread holds the Kafka offset un-ACKed for the full
     * duration of the job, so ACK is issued only after confirmed completion.
     * MAX_POLL_INTERVAL_MS (30 min) is already configured to accommodate this.
     *
     * Kafka concurrency=3 means up to 3 listener threads can run batch jobs
     * simultaneously; ISOLATION_READ_COMMITTED in BatchConfiguration prevents
     * ORA-08177 on the Spring Batch metadata tables.
     */
    @Bean
    public JobLauncher syncJobLauncher(JobRepository jobRepository) throws Exception {
        TaskExecutorJobLauncher launcher = new TaskExecutorJobLauncher();
        launcher.setJobRepository(jobRepository);
        launcher.setTaskExecutor(new SyncTaskExecutor());
        launcher.afterPropertiesSet();
        return launcher;
    }
}
