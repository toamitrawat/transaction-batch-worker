package com.transaction.batch.worker.config;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;
import org.springframework.beans.factory.annotation.Autowired;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@TestPropertySource(properties = {
    "csv.delimiter=|",
    "csv.skip-header=false",
    "csv.expected-field-count=10"
})
public class CsvPropertiesTest {

    @Autowired
    private CsvProperties csvProperties;

    @Test
    void testCustomDelimiter() {
        assertEquals("|", csvProperties.getDelimiter());
        assertEquals('|', csvProperties.getDelimiterChar());
    }

    @Test
    void testCustomSkipHeader() {
        assertFalse(csvProperties.isSkipHeader());
    }

    @Test
    void testCustomFieldCount() {
        assertEquals(10, csvProperties.getExpectedFieldCount());
    }
}

@SpringBootTest
@TestPropertySource(properties = {
    "csv.delimiter=,",
    "csv.skip-header=true",
    "csv.expected-field-count=8"
})
class CsvPropertiesCommaDelimiterTest {

    @Autowired
    private CsvProperties csvProperties;

    @Test
    void testCommaDelimiter() {
        assertEquals(",", csvProperties.getDelimiter());
        assertEquals(',', csvProperties.getDelimiterChar());
        assertTrue(csvProperties.isSkipHeader());
        assertEquals(8, csvProperties.getExpectedFieldCount());
    }
}

@SpringBootTest
class CsvPropertiesDefaultTest {

    @Autowired
    private CsvProperties csvProperties;

    @Test
    void testDefaultValues() {
        assertEquals("#", csvProperties.getDelimiter());
        assertEquals('#', csvProperties.getDelimiterChar());
        assertTrue(csvProperties.isSkipHeader());
        assertEquals(8, csvProperties.getExpectedFieldCount());
    }

    @Test
    void testEmptyDelimiterFallback() {
        csvProperties.setDelimiter("");
        assertEquals('#', csvProperties.getDelimiterChar());
        
        csvProperties.setDelimiter(null);
        assertEquals('#', csvProperties.getDelimiterChar());
    }
}