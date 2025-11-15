package com.transaction.batch.worker.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.math.BigDecimal;
import java.time.LocalDate;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class Transaction {
    
    private String transactionId;
    private String customerId;
    private String transNum;
    private LocalDate transactionDate;
    private BigDecimal withdrawalAmount;
    private BigDecimal depositAmount;
    private String transactionType;
    private BigDecimal balance;
}