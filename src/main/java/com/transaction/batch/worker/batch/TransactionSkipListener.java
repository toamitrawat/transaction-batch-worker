package com.transaction.batch.worker.batch;

import com.transaction.batch.worker.model.Transaction;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.SkipListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class TransactionSkipListener implements SkipListener<String[], Transaction> {

    @Override
    public void onSkipInRead(Throwable t) {
        log.error("Skipped record during READ phase. Error: {}", t.getMessage(), t);
    }

    @Override
    public void onSkipInProcess(String[] item, Throwable t) {
        // Log only non-PII identifiers. Never log raw customerId (item[0]) or full record.
        String transactionId = (item != null && item.length > 2) ? item[2] : "N/A";
        String maskedCustomerId = maskId(item != null && item.length > 0 ? item[0] : null);
        log.error("Skipped record during PROCESS phase. TransactionId={}, CustomerId(masked)={}, FieldCount={}, Error={}",
                transactionId, maskedCustomerId,
                item != null ? item.length : 0,
                t.getMessage(), t);
    }

    @Override
    public void onSkipInWrite(Transaction item, Throwable t) {
        // Log only the transaction ID — never log customer ID or financial amounts.
        log.error("Skipped record during WRITE phase. TransactionId={}, Error={}",
                item != null ? item.getTransactionId() : "N/A",
                t.getMessage(), t);
    }

    /**
     * Returns only the last 4 characters of an ID, masking the rest with '*'.
     * E.g. "CUST12345" -> "*****2345"
     */
    private String maskId(String id) {
        if (id == null || id.isEmpty()) {
            return "N/A";
        }
        int visibleChars = Math.min(4, id.length());
        return "*".repeat(id.length() - visibleChars) + id.substring(id.length() - visibleChars);
    }
}
