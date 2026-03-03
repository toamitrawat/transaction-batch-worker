package com.transaction.batch.worker.config;

import jakarta.validation.constraints.Min;
import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.validation.annotation.Validated;

@Configuration
@ConfigurationProperties(prefix = "csv")
@Validated
@Data
public class CsvProperties {
    
    /**
     * CSV field delimiter character (default: #)
     * Can be changed to comma (,), pipe (|), tab (\t), etc.
     */
    private String delimiter = "#";
    
    /**
     * Whether to skip the first row as header (default: true)
     */
    private boolean skipHeader = true;
    
    /**
     * Expected number of fields per record (default: 8)
     */
    @Min(value = 1, message = "csv.expected-field-count must be at least 1")
    private int expectedFieldCount = 8;
    
    /**
     * Get the delimiter as a char for CSV parsing
     */
    public char getDelimiterChar() {
        if (delimiter == null || delimiter.isEmpty()) {
            return '#'; // Default fallback
        }
        return delimiter.charAt(0);
    }
}