package com.banking.accountservice.entity;


import jakarta.persistence.*;

import java.math.BigDecimal;

@Entity
@Table
public class Account{

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private String id;


    private String accountNumber;

    private String email;

    private String phone;

    private AccountStatus accountStatus;

    @Enumerated(EnumType.STRING)
    private AcountType acountType;

    private BigDecimal balance;




}