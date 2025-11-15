package com.transaction.batch.worker.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

@Configuration
@ConfigurationProperties(prefix = "csv")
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