package com.transaction.batch.worker.batch;

import com.transaction.batch.worker.model.Transaction;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;

import static org.junit.jupiter.api.Assertions.*;

public class TransactionItemProcessorTest {

    private TransactionItemProcessor processor;

    @BeforeEach
    void setUp() {
        processor = new TransactionItemProcessor();
    }

    @Test
    void testProcessValidRecord() throws Exception {
        // Given - Sample record with # delimiter format
        String[] record = {
            "673440",           // customerId
            "245894",           // trans_num
            "MGEIQ3RW9Q",       // transaction_id
            "2021-12-23",       // transaction_date
            "4459.12",          // withdrawal_amount
            "3011.44",          // deposit_amount
            "CREDIT",           // transaction_type
            "70945.54"          // balance
        };

        // When
        Transaction result = processor.process(record);

        // Then
        assertNotNull(result);
        assertEquals("673440", result.getCustomerId());
        assertEquals("245894", result.getTransNum());
        assertEquals("MGEIQ3RW9Q", result.getTransactionId());
        assertEquals(LocalDate.of(2021, 12, 23), result.getTransactionDate());
        assertEquals(new BigDecimal("4459.12"), result.getWithdrawalAmount());
        assertEquals(new BigDecimal("3011.44"), result.getDepositAmount());
        assertEquals("CREDIT", result.getTransactionType());
        assertEquals(new BigDecimal("70945.54"), result.getBalance());
    }

    @Test
    void testProcessSecondValidRecord() throws Exception {
        // Given - Second sample record
        String[] record = {
            "401004",           // customerId
            "747963",           // trans_num
            "Q2M88DH64S",       // transaction_id
            "2022-11-11",       // transaction_date
            "8775.47",          // withdrawal_amount
            "1224.05",          // deposit_amount
            "DEBIT",            // transaction_type
            "41002.02"          // balance
        };

        // When
        Transaction result = processor.process(record);

        // Then
        assertNotNull(result);
        assertEquals("401004", result.getCustomerId());
        assertEquals("747963", result.getTransNum());
        assertEquals("Q2M88DH64S", result.getTransactionId());
        assertEquals(LocalDate.of(2022, 11, 11), result.getTransactionDate());
        assertEquals(new BigDecimal("8775.47"), result.getWithdrawalAmount());
        assertEquals(new BigDecimal("1224.05"), result.getDepositAmount());
        assertEquals("DEBIT", result.getTransactionType());
        assertEquals(new BigDecimal("41002.02"), result.getBalance());
    }

    @Test
    void testProcessIncompleteRecord() throws Exception {
        // Given - Record with only 5 fields (missing 3)
        String[] record = {"673440", "245894", "MGEIQ3RW9Q", "2021-12-23", "4459.12"};

        // When
        Transaction result = processor.process(record);

        // Then
        assertNull(result); // Should be skipped
    }

    @Test
    void testProcessInvalidDate() throws Exception {
        // Given - Record with invalid date
        String[] record = {
            "673440", "245894", "MGEIQ3RW9Q", "2021-13-45", // Invalid date
            "4459.12", "3011.44", "CREDIT", "70945.54"
        };

        // When
        Transaction result = processor.process(record);

        // Then
        assertNull(result); // Should be skipped due to invalid date
    }

    @Test
    void testProcessEmptyAmounts() throws Exception {
        // Given - Record with empty amount fields
        String[] record = {
            "673440", "245894", "MGEIQ3RW9Q", "2021-12-23",
            "", "", "CREDIT", "70945.54" // Empty withdrawal and deposit amounts
        };

        // When
        Transaction result = processor.process(record);

        // Then
        assertNotNull(result);
        assertEquals(BigDecimal.ZERO, result.getWithdrawalAmount());
        assertEquals(BigDecimal.ZERO, result.getDepositAmount());
    }

    @Test
    void testProcessInvalidAmounts() throws Exception {
        // Given - Record with invalid numeric amounts
        String[] record = {
            "673440", "245894", "MGEIQ3RW9Q", "2021-12-23",
            "invalid", "also_invalid", "CREDIT", "70945.54"
        };

        // When
        Transaction result = processor.process(record);

        // Then
        assertNotNull(result);
        assertEquals(BigDecimal.ZERO, result.getWithdrawalAmount()); // Defaulted to zero
        assertEquals(BigDecimal.ZERO, result.getDepositAmount());    // Defaulted to zero
    }

    @Test
    void testProcessHeaderRow() throws Exception {
        // Given - Header row
        String[] headerRecord = {
            "customerId", "trans_num", "transaction_id", "transaction_date",
            "withdrawal_amount", "deposit_amount", "transaction_type", "balance"
        };

        // When
        Transaction result = processor.process(headerRecord);

        // Then
        assertNull(result); // Should be skipped due to invalid date format
    }
}