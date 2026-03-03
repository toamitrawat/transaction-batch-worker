package com.transaction.batch.worker.batch;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.opencsv.CSVParser;
import com.opencsv.CSVParserBuilder;
import com.opencsv.CSVReader;
import com.opencsv.CSVReaderBuilder;
import com.opencsv.exceptions.CsvException;
import com.transaction.batch.worker.config.CsvProperties;
import com.transaction.batch.worker.model.PartitionData;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.item.ItemReader;
import org.springframework.batch.item.NonTransientResourceException;
import org.springframework.batch.item.ParseException;
import org.springframework.batch.item.UnexpectedInputException;
import org.springframework.beans.factory.annotation.Autowired;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;

@Slf4j
public class S3CsvItemReader implements ItemReader<String[]> {

    @Autowired
    private S3Client s3Client;

    @Autowired
    private CsvProperties csvProperties;

    private final ObjectMapper objectMapper = new ObjectMapper();
    private PartitionData partitionData;
    private CSVReader csvReader;
    private BufferedReader bufferedReader;
    private ResponseInputStream<GetObjectResponse> s3InputStream;
    private boolean initialized = false;
    private boolean headerSkipped = false;

    public S3CsvItemReader(String partitionDataJson) {
        try {
            if (partitionDataJson != null) {
                this.partitionData = objectMapper.readValue(partitionDataJson, PartitionData.class);
            }
        } catch (JsonProcessingException e) {
            log.error("Failed to parse partition data JSON: {}", e.getMessage(), e);
            throw new RuntimeException("Invalid partition data", e);
        }
    }

    @Override
    public String[] read() throws Exception, UnexpectedInputException, ParseException, NonTransientResourceException {
        if (!initialized) {
            initializeReader();
            // Only mark initialized after successful setup (fix #6)
            initialized = true;
        }

        if (csvReader == null) {
            return null;
        }

        // Skip the first record unconditionally when skipHeader=true (fix #20).
        // Removes the fragile content-based "customerid" detection.
        if (csvProperties.isSkipHeader() && !headerSkipped) {
            headerSkipped = true;
            String[] firstRecord = csvReader.readNext();
            if (firstRecord == null) {
                closeResources();
                return null;
            }
            log.debug("Skipped header row for partition {}", partitionData.getPartitionNumber());
        }

        // Read next record, closing resources on error to prevent leaks (fix #6)
        String[] record;
        try {
            record = csvReader.readNext();
        } catch (Exception e) {
            log.error("Error reading CSV record for partition {}: {}", partitionData.getPartitionNumber(), e.getMessage());
            closeResources();
            throw e;
        }

        if (record == null) {
            closeResources();
        }

        return record;
    }

    private void initializeReader() throws IOException, CsvException {
        if (partitionData == null) {
            log.error("Partition data is null, cannot initialize reader");
            throw new IllegalStateException("Partition data is required");
        }

        // Validate byte-range before making the S3 request (fix #22)
        partitionData.validateByteRange();

        log.info("Initializing streaming S3 CSV reader for partition {}, bytes {}-{}, delimiter: '{}'",
                partitionData.getPartitionNumber(),
                partitionData.getStartByte(),
                partitionData.getEndByte(),
                csvProperties.getDelimiter());

        try {
            GetObjectRequest getObjectRequest = GetObjectRequest.builder()
                    .bucket(partitionData.getBucketName())
                    .key(partitionData.getKey())
                    .range("bytes=" + partitionData.getStartByte() + "-" + partitionData.getEndByte())
                    .build();

            s3InputStream = s3Client.getObject(getObjectRequest);
            bufferedReader = new BufferedReader(new InputStreamReader(s3InputStream, StandardCharsets.UTF_8));

            CSVParser parser = new CSVParserBuilder()
                    .withSeparator(csvProperties.getDelimiterChar())
                    .build();

            csvReader = new CSVReaderBuilder(bufferedReader)
                    .withCSVParser(parser)
                    .build();

            log.info("Streaming CSV reader initialized for partition {}", partitionData.getPartitionNumber());

        } catch (Exception e) {
            // Clean up any partially opened resources to prevent leaks (fix #6)
            log.error("Failed to initialize S3 CSV reader for partition {}: {}",
                    partitionData.getPartitionNumber(), e.getMessage());
            closeResources();
            throw e;
        }
    }

    /**
     * Closes all open resources (S3 stream, readers)
     */
    private void closeResources() {
        try {
            if (csvReader != null) {
                csvReader.close();
                log.debug("Closed CSV reader for partition {}", partitionData.getPartitionNumber());
            }
        } catch (IOException e) {
            log.warn("Error closing CSV reader: {}", e.getMessage());
        } finally {
            csvReader = null;
        }

        try {
            if (bufferedReader != null) {
                bufferedReader.close();
            }
        } catch (IOException e) {
            log.warn("Error closing buffered reader: {}", e.getMessage());
        } finally {
            bufferedReader = null;
        }

        try {
            if (s3InputStream != null) {
                s3InputStream.close();
                log.debug("Closed S3 input stream for partition {}", partitionData.getPartitionNumber());
            }
        } catch (IOException e) {
            log.warn("Error closing S3 input stream: {}", e.getMessage());
        } finally {
            s3InputStream = null;
        }
    }
}
