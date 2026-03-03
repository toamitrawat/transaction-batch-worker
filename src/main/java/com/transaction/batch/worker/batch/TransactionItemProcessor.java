package com.transaction.batch.worker.batch;

import com.transaction.batch.worker.config.CsvProperties;
import com.transaction.batch.worker.model.Transaction;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.item.ItemProcessor;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;

@Slf4j
@RequiredArgsConstructor
public class TransactionItemProcessor implements ItemProcessor<String[], Transaction> {

    private static final DateTimeFormatter DATE_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd");

    private final CsvProperties csvProperties;

    @Override
    public Transaction process(String[] record) throws Exception {
        if (record.length < csvProperties.getExpectedFieldCount()) {
            throw new IllegalArgumentException(
                String.format("Incomplete record: expected %d fields, got %d", 
                    csvProperties.getExpectedFieldCount(), record.length));
        }

        Transaction transaction = new Transaction();
        // Field mapping based on format: customerId#trans_num#transaction_id#transaction_date#withdrawal_amount#deposit_amount#transaction_type#balance
        transaction.setCustomerId(record[0].trim());           // customerId
        transaction.setTransNum(record[1].trim());             // trans_num  
        transaction.setTransactionId(record[2].trim());        // transaction_id
        
        // Parse transaction_date (format: yyyy-MM-dd)
        try {
            transaction.setTransactionDate(LocalDate.parse(record[3].trim(), DATE_FORMATTER));
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException(
                String.format("Invalid date format in record: %s", record[3]), e);
        }
        
        // Parse amounts
        transaction.setWithdrawalAmount(parseBigDecimal(record[4], "withdrawal_amount"));
        transaction.setDepositAmount(parseBigDecimal(record[5], "deposit_amount"));
        transaction.setTransactionType(record[6].trim());      // transaction_type
        transaction.setBalance(parseBigDecimal(record[7], "balance"));

        log.debug("Processed transaction: {} for customer: {}", 
                 transaction.getTransactionId(), transaction.getCustomerId());
        return transaction;
    }

    private BigDecimal parseBigDecimal(String value, String fieldName) {
        String cleanValue = value.trim();
        if (cleanValue.isEmpty()) {
            return BigDecimal.ZERO;
        }
        try {
            return new BigDecimal(cleanValue);
        } catch (NumberFormatException e) {
            // Non-empty but unparseable — reject the record so Spring Batch skip logic fires
            throw new IllegalArgumentException(
                String.format("Invalid %s value '%s': not a valid number", fieldName, value), e);
        }
    }
}