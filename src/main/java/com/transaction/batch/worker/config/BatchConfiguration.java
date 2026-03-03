package com.transaction.batch.worker.config;

import com.transaction.batch.worker.model.Transaction;
import com.transaction.batch.worker.batch.S3CsvItemReader;
import com.transaction.batch.worker.batch.TransactionItemProcessor;
import com.transaction.batch.worker.batch.TransactionItemWriter;
import com.transaction.batch.worker.batch.TransactionSkipListener;
import com.transaction.batch.worker.batch.BatchJobStatsListener;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.repository.support.JobRepositoryFactoryBean;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.launch.support.RunIdIncrementer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Isolation;

import javax.sql.DataSource;

@Configuration
@RequiredArgsConstructor
@Slf4j
public class BatchConfiguration {

    private final PlatformTransactionManager transactionManager;
    private final TransactionSkipListener transactionSkipListener;
    private final BatchJobStatsListener batchJobStatsListener;
    private final JdbcTemplate jdbcTemplate;
    private final DataSource dataSource;
    private final CsvProperties csvProperties;

    /**
     * Custom JobRepository with READ_COMMITTED isolation level to avoid ORA-08177 errors.
     * Oracle's default SERIALIZABLE isolation causes conflicts when multiple jobs start simultaneously.
     */
    @Bean
    @Primary
    public JobRepository jobRepository() throws Exception {
        JobRepositoryFactoryBean factory = new JobRepositoryFactoryBean();
        factory.setDataSource(dataSource);
        factory.setTransactionManager(transactionManager);
        factory.setIsolationLevelForCreate("ISOLATION_READ_COMMITTED");
        factory.afterPropertiesSet();
        log.info("JobRepository configured with ISOLATION_READ_COMMITTED for Oracle compatibility");
        return factory.getObject();
    }

    @Bean
    public Job transactionProcessingJob() throws Exception {
        return new JobBuilder("transactionProcessingJob", jobRepository())
                .incrementer(new RunIdIncrementer())
                .listener(batchJobStatsListener)
                .start(processPartitionStep())
                .build();
    }

    @Bean
    public Step processPartitionStep() throws Exception {
        return new StepBuilder("processPartitionStep", jobRepository())
                .<String[], Transaction>chunk(1000, transactionManager)
                .reader(s3CsvItemReader(null))
                .processor(transactionItemProcessor())
                .writer(transactionItemWriter())
                .faultTolerant()
                .retryLimit(3)
                .retry(org.springframework.dao.TransientDataAccessException.class)
                .retry(org.springframework.dao.DeadlockLoserDataAccessException.class)
                .retry(org.springframework.dao.CannotAcquireLockException.class)
                .skipLimit(10000)
                // Only skip data-quality exceptions — DB errors must fail the job, not silently skip records
                .skip(IllegalArgumentException.class)
                .skip(org.springframework.batch.item.ItemStreamException.class)
                .listener(transactionSkipListener)
                .build();
    }

    @Bean
    @StepScope
    public S3CsvItemReader s3CsvItemReader(@Value("#{jobParameters['partitionData']}") String partitionDataJson) {
        return new S3CsvItemReader(partitionDataJson);
    }

    @Bean
    public TransactionItemProcessor transactionItemProcessor() {
        return new TransactionItemProcessor(csvProperties);
    }

    @Bean
    public TransactionItemWriter transactionItemWriter() {
        return new TransactionItemWriter(jdbcTemplate);
    }
}