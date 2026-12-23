package com.banking.notificationservice.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.Map;

@Service
@Slf4j
public class NotificationService {

    @KafkaListener(topics = "transaction.otp.generated")
    public void consumeOTPGenerated(
            @Payload Map<String, Object> payload
    ){
        try{
            String accountNumber = (String) payload.get("accountNumber");
            String otp = (String) payload.get("otp");
            String transactionId = (String) payload.get("transactionId");
            String amount =  payload.get("amount").toString();
            String reason = (String) payload.get("reason");

            sendAlert(accountNumber,
                    "TRANSACTION VERIFICATION REQUIRED",
                    String.format(
                            "Suspicious activity detected on your account "
                            +"Reason: %s "
                            +"A transaction of %s is pending verification"
                            +"Your OTP is: %s. Valid for 5 minutes. "
                            +"If this was'nt you - ignore this message."
                    )
            );
        }
        catch(Exception e){
            log.error("Error while sending OTP: {}", e.getMessage());
        }
    }


    @KafkaListener(topics = "transaction.completed")
    public void consumeTransactionCompleted(
            @Payload Map<String, Object> payload
    ) {

        try{
            String senderAccount = (String) payload.get(
                    "senderAccountNumber"
            );
            String receiverAccount = (String) payload.get(
                    "receiverAccountNumber"
            );
            String amount = payload.get(
                    "amount"
            ).toString();

            // Debit Alert
            sendAlert(senderAccount,
                    "Debit Alert",
                    String.format(
                            "%s debited from account %s",
                            amount, senderAccount
                    )
            );

            //Credit Alert
            sendAlert(receiverAccount,
                    "Credit Alert",
                    String.format(
                            "%s credited from account %s",
                            amount, receiverAccount
                    )
            );
        }
        catch (Exception e){
            log.error("Error sending transaction notification : {}", e.getMessage());
        }
        log.info("Transaction consumed Notification");

    }

//topics came from TransactionService.java
    @KafkaListener(topics = "fraud.detected" )
    public void consumeFraudDetected(
            @Payload Map<String, Object> payload
    ){

        try {
            String accNo = (String) payload.get("accountNumber");
            String reason = (String) payload.get("reason");

            sendAlert(accNo,
                    "Suspicious activity detected",
                    String.format(
                            "Your acc %s has been blocked" +
                                    "Reason: %s" +
                                    "Please contact your bank immediately",
                            accNo,reason
                    ));
        }
        catch (Exception e){
            log.error("Notification of fraud detected: {}", e.getMessage());
        }
    }

    @KafkaListener(topics = "transaction.refunded")
    public void consumeTransactionRefunded(
            @Payload Map<String, Object> payload
    ){

        try {
            String accNo = (String) payload.get("accountNumber");
            String amount = payload.get("amount").toString();
            String reason = (String) payload.get("reason");


            sendAlert(accNo,
                    "Refunded Amount processed",
                    String.format(
                            "your total refunded amount is %s " +
                                    "transferred to your bank ",
                            "Reason : %s" +
                                    "to  accountNumber : %s",
                            amount, reason, accNo
                    ));
        }
        catch (Exception e){
            log.error("Notification of amount refunded: {}", e.getMessage());
        }

    }


    @KafkaListener(topics = "payment.completed")
    public void consumePaymentCompleted(
            @Payload Map<String,Object> payload
    ){
        try{
            String accNo = (String) payload.get("accountNumber");
            String amount = payload.get("amount").toString();

            sendAlert(accNo,
                    "Payment processed",
                    "Your Payment is completed with amount : %s" + amount
                    );
        }
        catch (Exception e){
            log.error("Notification of payment Completed: {}", e.getMessage());
        }
    }

    @KafkaListener(topics = "payment.failed")
    public void consumePaymentFailed(
            @Payload Map<String,Object> payload
    ){
        try{
            String accNo = (String) payload.get("accountNumber");
            String amount = payload.get("amount").toString();
            String reason = (String) payload.get("reason");

            sendAlert(accNo,
                    "Payment Failed",
                    String.format(
                            "Your Payment Failed due to reason : %s" +
                                    "Please try again later in sometime",
                            amount
                    )
            );
        }
        catch (Exception e){
            log.error("Notification of payment failed: {}", e.getMessage());
        }
    }



    private void sendAlert(String accountNumber, String subject, String message){

        log.info("------------------------------------------------------");
        log.info("Account: {}", accountNumber);
        log.info("Subject: {}",subject);
        log.info("Message: {}", message);
        log.info("------------------------------------------------------");

    }
}
