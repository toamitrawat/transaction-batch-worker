package com.transaction.batch.worker.batch;

import com.transaction.batch.worker.config.CsvProperties;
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
        CsvProperties csvProperties = new CsvProperties();
        // default expectedFieldCount = 8, skipHeader = true, delimiter = "#"
        processor = new TransactionItemProcessor(csvProperties);
    }

    @Test
    void testProcessValidRecord() throws Exception {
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

        Transaction result = processor.process(record);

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

        Transaction result = processor.process(record);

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
    void testProcessIncompleteRecord() {
        // Record with only 5 fields (missing 3) — processor throws IllegalArgumentException
        String[] record = {"673440", "245894", "MGEIQ3RW9Q", "2021-12-23", "4459.12"};

        assertThrows(IllegalArgumentException.class, () -> processor.process(record));
    }

    @Test
    void testProcessInvalidDate() {
        // Record with an invalid date — processor throws IllegalArgumentException
        String[] record = {
            "673440", "245894", "MGEIQ3RW9Q", "2021-13-45",
            "4459.12", "3011.44", "CREDIT", "70945.54"
        };

        assertThrows(IllegalArgumentException.class, () -> processor.process(record));
    }

    @Test
    void testProcessEmptyAmounts() throws Exception {
        // Empty amount fields are allowed (optional) and default to ZERO
        String[] record = {
            "673440", "245894", "MGEIQ3RW9Q", "2021-12-23",
            "", "", "CREDIT", "70945.54"
        };

        Transaction result = processor.process(record);

        assertNotNull(result);
        assertEquals(BigDecimal.ZERO, result.getWithdrawalAmount());
        assertEquals(BigDecimal.ZERO, result.getDepositAmount());
    }

    @Test
    void testProcessInvalidAmounts() {
        // Non-empty, non-numeric amounts must throw so Spring Batch skip fires (Fix #4)
        String[] record = {
            "673440", "245894", "MGEIQ3RW9Q", "2021-12-23",
            "invalid", "also_invalid", "CREDIT", "70945.54"
        };

        assertThrows(IllegalArgumentException.class, () -> processor.process(record));
    }

    @Test
    void testProcessHeaderRow() {
        // Header row has an invalid date field — throws IllegalArgumentException
        String[] headerRecord = {
            "customerId", "trans_num", "transaction_id", "transaction_date",
            "withdrawal_amount", "deposit_amount", "transaction_type", "balance"
        };

        assertThrows(IllegalArgumentException.class, () -> processor.process(headerRecord));
    }
}
