package com.banking.accountservice.dto;

import com.banking.accountservice.entity.AccountStatus;
import com.banking.accountservice.entity.AcountType;
import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Data
public class AccountResponse {



    private String id;
    private String accountNumber;
    private String accountHolderName;
    private String email;
    private String phone;
    private AccountStatus accountStatus;
    private AcountType acountType;
    private BigDecimal balance;
    private LocalDateTime createdAt;
    private BigDecimal dailyTransactionLimit;


}
