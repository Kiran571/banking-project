package com.banking.transactionservice.service;


import com.banking.transactionservice.client.AccountServiceClient;
import com.banking.transactionservice.dto.TransactionRequest;
import com.banking.transactionservice.dto.TransactionResponse;
import com.banking.transactionservice.entity.Transaction;
import com.banking.transactionservice.entity.TransactionStatus;
import com.banking.transactionservice.entity.TransactionType;
import com.banking.transactionservice.event.TransactionCompletedEvent;
import com.banking.transactionservice.event.TransactionInitiatedEvent;
import com.banking.transactionservice.repository.TransactionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionService {

    private final TransactionRepository transactionRepository;
    private final AccountServiceClient accountServiceClient;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final RedisTemplate<String, String> redisTemplate;



    private static final String TRANSACTION_INITIATED_TOPIC = "transaction.initiated";
    private static final String TRANSACTION_COMPLETED_TOPIC="transaction.completed";
    private static final String TRANSACTION_REFUNDED_TOPIC="transaction.refunded";
    private static final String FRAUD_DETECTED_TOPIC="fraud.detected";

    /*
    SAGA Step 1 : Initiate transfer
    Deducts from sender via feign
    Saves transaction as PROCESSING
    Publish event to Kafka for fraud check
    Returns
    @param request
    @return
     */


    /*
    format :
    controller - public ResponseEntity<TransactionResponse> transfer(@Valid @RequestBody TransactionRequest request){}
    public <returnType>

     */
    public TransactionResponse transfer(TransactionRequest request){
        log.info("SAGA START - Transfer: {} -> {} amount: {}",
                request.getSenderAccountNumber(),
                request.getReceiverAccountNumber(),
                request.getAmount()
                );
        // SAGA Step 1 : Deduct from sender

        accountServiceClient.deductBalance(
                request.getSenderAccountNumber(),
                request.getAmount()
        );

        Transaction transaction =new Transaction();
        transaction.setSenderAccountNumber(request.getSenderAccountNumber());
        transaction.setReceiverAccountNumber(request.getReceiverAccountNumber());
        transaction.setAmount(request.getAmount());
        transaction.setType(TransactionType.TRANSFER);
        transaction.setStatus(TransactionStatus.PROCESSING);
        transaction.setDescription(request.getDescription());
        transaction.setReferenceNumber(UUID.randomUUID().toString());

        Transaction savedTransaction = transactionRepository.save(transaction);

        log.info("Transaction saved as PROCESSING: {}", savedTransaction.getId());

        // SAGA Step 2 : Publish for fraud check
        TransactionInitiatedEvent event = new TransactionInitiatedEvent(
                savedTransaction.getId(),
                savedTransaction.getSenderAccountNumber(),
                savedTransaction.getReceiverAccountNumber(),
                savedTransaction.getAmount(),
                savedTransaction.getDescription()
        );

        kafkaTemplate.send(TRANSACTION_INITIATED_TOPIC, savedTransaction.getId(),event);
        log.info("SAGA Step 2 - TransactionInitiatedEvent published : {}", savedTransaction.getId());


        return mapToResponse(savedTransaction);
    }

    private TransactionResponse mapToResponse(Transaction transaction){

        TransactionResponse response = new TransactionResponse();
        response.setId(transaction.getId());
        response.setSenderAccountNumber(transaction.getSenderAccountNumber());
        response.setReceiverAccountNumber(transaction.getReceiverAccountNumber());
        response.setAmount(transaction.getAmount());
        response.setDescription(transaction.getDescription());
        response.setType(transaction.getType());
        response.setStatus(transaction.getStatus());
        response.setReferenceNumber(transaction.getReferenceNumber());
        response.setCreatedAt(transaction.getCreatedAt());
        response.setCompletedAt(transaction.getCompletedAt());


        return response;
    }

    public TransactionResponse getTransaction(String transactionId){
        log.info("Starting with getTransactionID Method");

        return mapToResponse(transactionRepository.findById(transactionId)
                .orElseThrow(() -> new RuntimeException(
                        "Transaction not found: "+transactionId
                )));
    }

    public List<TransactionResponse> getTransactionHistory(String accountNumber){
        return transactionRepository
                .findBySenderAccountNumberOrderByCreatedAtDesc(accountNumber)
                .stream()
                .map(this::mapToResponse)
                .collect(Collectors.toList());
    }


    public TransactionResponse verifyOTP(String transactionID, String otp){
        log.info("OTP verification for the transaction: {}", transactionID);

        Transaction transaction = transactionRepository.findById(transactionID)
                .orElseThrow(()-> new RuntimeException(
                        "Transaction not found"+ transactionID
                ));
        String otpKey = "verification:otp" + transactionID;
        String storedOTP = redisTemplate.opsForValue().get(otpKey);

        if(storedOTP == null){
            log.warn("OTP expired for transaction : {}", transactionID);
            compensateTransaction(transaction, "OTP expired - transaction cancelled and amount refunded");
            return mapToResponse(transaction);
        }

        if (!storedOTP.equals(otp)){
            log.warn("Incorrect OTP entered: {}", transactionID);
            redisTemplate.delete(otpKey);
            blockAccountandCompensate(transaction,
                    "Wrong OTP received - transaction cancelled, "+
                    "account blocked for security");
            return  mapToResponse(transaction);


        }

        //OTP correct - complete transaction

            log.info("OTP verified : {}", transactionID);
            redisTemplate.delete(otpKey);
            completeTransaction(transaction);



        return  mapToResponse(transaction);
    }

    private void compensateTransaction(Transaction transaction, String reason){
        log.warn("SAGA Compensation - refunding: {} amount: {}",
                transaction.getSenderAccountNumber(),
                transaction.getAmount()
                );

        //Credit money back to sender account - synchronously
        accountServiceClient.creditBalance(
                transaction.getSenderAccountNumber(),
                transaction.getAmount()
        );

        transaction.setStatus(TransactionStatus.FLAGGED);
        transaction.setFailureReason(reason + " - SAGA Compensation executed, amount refunded at "+ LocalDateTime.now());
        transactionRepository.save(transaction);

        //Publich refund event - notification service will alert the user
        Map<String, Object> refundEvent = new HashMap<>();
        refundEvent.put("transactionId", transaction.getId());
        refundEvent.put("senderAccountNumber", transaction.getSenderAccountNumber());
        refundEvent.put("amount", transaction.getAmount());
        refundEvent.put("reason", reason);

        //send(topic, id, event)
        kafkaTemplate.send(TRANSACTION_REFUNDED_TOPIC, transaction.getId(), refundEvent);

        log.info("SAGA Compensation Completed event %s : {}", transaction.getAmount(), transaction.getSenderAccountNumber());

    }


    private void completeTransaction(Transaction transaction){
        log.info("Your Transaction is completed");
        transaction.setStatus(TransactionStatus.COMPLETED
        );
        transaction.setCompletedAt(LocalDateTime.now());
        transactionRepository.save(transaction);

        TransactionCompletedEvent completedEvent = new TransactionCompletedEvent(
                transaction.getId(),
                transaction.getSenderAccountNumber(),
                transaction.getReceiverAccountNumber(),
                transaction.getAmount(),
                transaction.getDescription()
        );

        kafkaTemplate.send(TRANSACTION_COMPLETED_TOPIC, transaction.getId(), completedEvent);

        log.info("SAGA Completed event %s : {}", transaction.getId());

    }

    private void blockAccountandCompensate(Transaction transaction, String reason){

        //Publish fraud.detected -> Account Service to bloc the account
        Map<String, Object> blockAccountEvent = new HashMap<>();
        blockAccountEvent.put("transactionId",transaction.getId());
        blockAccountEvent.put("senderAccountNumber",transaction.getSenderAccountNumber());
        blockAccountEvent.put("reason",reason);


        kafkaTemplate.send(FRAUD_DETECTED_TOPIC, transaction.getSenderAccountNumber(), blockAccountEvent);
        log.info("fraud.detected published - acc : {} will be blocked,contact topo bank", transaction.getSenderAccountNumber());


        // SAGA Compensation -refunding to sender
        compensateTransaction(transaction,reason);


    }

    public void processCleanResult(String transactionId){

        Transaction transaction = transactionRepository.findById(transactionId)
                .orElseThrow(() -> new RuntimeException("Transaction not found" + transactionId));

        if (transaction.getStatus() != TransactionStatus.PROCESSING){
            log.warn("Transaction {} not PROCESSING - skipping", transactionId);
            return;
        }

        completeTransaction(transaction);

    }


}
