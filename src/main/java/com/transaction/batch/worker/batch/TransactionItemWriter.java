package com.transaction.batch.worker.batch;

import com.transaction.batch.worker.model.Transaction;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.item.Chunk;
import org.springframework.batch.item.ItemWriter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Date;
import java.sql.Types;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

@Slf4j
@RequiredArgsConstructor
public class TransactionItemWriter implements ItemWriter<Transaction> {

    private final JdbcTemplate jdbcTemplate;

    // APPEND_VALUES hint bypasses the buffer cache for VALUES-based inserts, reducing undo/redo
    // overhead at scale. Verify behaviour on your Oracle version before enabling in production.
    private static final String INSERT_SQL =
        "INSERT /*+ APPEND_VALUES */ INTO TRANSACTION (TRANSACTION_ID, CUSTOMER_ID, TRANS_NUM, TRANSACTION_DATE, " +
        "WITHDRAWAL_AMOUNT, DEPOSIT_AMOUNT, TRANSACTION_TYPE, BALANCE) " +
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?) " +
        "LOG ERRORS INTO ERR$_TRANSACTION REJECT LIMIT UNLIMITED";

    @Override
    public void write(Chunk<? extends Transaction> chunk) throws Exception {
        List<Transaction> transactions = chunk.getItems().stream()
                .filter(transaction -> transaction != null) // Filter out null items (skipped records)
                .collect(Collectors.toList());

        if (transactions.isEmpty()) {
            log.warn("No valid transactions to write in this chunk");
            return;
        }

        log.info("Writing {} transactions to database using JDBC batch", transactions.size());
        
        int[] updateCounts = jdbcTemplate.batchUpdate(INSERT_SQL, new BatchPreparedStatementSetter() {
            @Override
            public void setValues(PreparedStatement ps, int i) throws SQLException {
                Transaction transaction = transactions.get(i);
                ps.setString(1, transaction.getTransactionId());
                ps.setString(2, transaction.getCustomerId());
                ps.setString(3, transaction.getTransNum());
                // Guard against null transactionDate — insert SQL NULL rather than throw NPE
                if (transaction.getTransactionDate() != null) {
                    ps.setDate(4, Date.valueOf(transaction.getTransactionDate()));
                } else {
                    ps.setNull(4, Types.DATE);
                }
                ps.setBigDecimal(5, transaction.getWithdrawalAmount());
                ps.setBigDecimal(6, transaction.getDepositAmount());
                ps.setString(7, transaction.getTransactionType());
                ps.setBigDecimal(8, transaction.getBalance());
            }

            @Override
            public int getBatchSize() {
                return transactions.size();
            }
        });
        
        int actualInserted = Arrays.stream(updateCounts).sum();
        log.info("Batch insert completed: {}/{} rows inserted", actualInserted, transactions.size());
    }
}