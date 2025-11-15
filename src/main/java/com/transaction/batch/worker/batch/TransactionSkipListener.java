package com.transaction.batch.worker.batch;

import com.transaction.batch.worker.model.Transaction;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.SkipListener;
import org.springframework.stereotype.Component;

import java.util.Arrays;

@Slf4j
@Component
public class TransactionSkipListener implements SkipListener<String[], Transaction> {

    @Override
    public void onSkipInRead(Throwable t) {
        log.error("Skipped record during READ phase. Error: {}", t.getMessage(), t);
    }

    @Override
    public void onSkipInProcess(String[] item, Throwable t) {
        log.error("Skipped record during PROCESS phase. Record: {} | Error: {}", 
                Arrays.toString(item), t.getMessage(), t);
        
        // Log detailed information about the skipped record
        if (item != null && item.length > 0) {
            log.error("Skipped record details - Customer ID: {}, Transaction ID: {}, Fields count: {}", 
                    item.length > 0 ? item[0] : "N/A",
                    item.length > 2 ? item[2] : "N/A",
                    item.length);
        }
    }

    @Override
    public void onSkipInWrite(Transaction item, Throwable t) {
        log.error("Skipped record during WRITE phase. Transaction: {} | Customer: {} | Error: {}", 
                item != null ? item.getTransactionId() : "N/A",
                item != null ? item.getCustomerId() : "N/A",
                t.getMessage(), t);
        
        // Log full transaction details for debugging
        if (item != null) {
            log.error("Failed transaction details: {}", item);
        }
    }
}
