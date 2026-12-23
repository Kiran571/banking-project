package com.banking.accountservice.service;


import lombok.AllArgsConstructor;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.Map;

@Slf4j
@Service
@RequiredArgsConstructor
public class AccountEventConsumer {

    private final AccountService accountService;
    /*
    Consume transaction.completed event from Kafka
    Credits receiver account
    @param payload
     */
    @KafkaListener(topics = "transaction.completed")
    public void consumeTransactionCompleted(
            @Payload Map<String, Object> payload
    ){

    try {
        String receiverAccount = (String) payload.get("receiverAccountNumber");
        BigDecimal amount = new BigDecimal(payload.get("amount").toString());

        log.info("Crediting account : {} amount : {}", receiverAccount, amount);
        accountService.creditBalance(receiverAccount, amount);
    }
    catch (Exception e){
        log.error("Error crediting account : {} ", e.getMessage());
    }

    }


    /*
    Consume fraud.detected event from Kafka
    Blocks the flagged account
    @param payload
     */
    @KafkaListener(topics = "fraud.detected")
    public void consumeFraudDetected(
            @Payload Map<String, Object> payload
    ){

        try{
            String accountNumber =(String) payload.get("accountNumber");
            log.info("Fraud detected on account : {} ", accountNumber);

            accountService.blockAccount(accountNumber);
        }
        catch (Exception e){
            log.error("Blocking the account : {} ", e.getMessage());
        }
    }

}
