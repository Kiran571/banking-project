package com.banking.paymentservice.service;


import com.banking.paymentservice.dto.CreatePaymentRequest;
import com.banking.paymentservice.dto.PaymentOrderResponse;
import com.banking.paymentservice.entity.Payment;
import com.banking.paymentservice.entity.PaymentStatus;
import com.banking.paymentservice.repos.PaymentRespository;
import com.razorpay.Order;
import com.razorpay.RazorpayClient;
import com.razorpay.RazorpayException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.json.JSONObject;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;



import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@Service
@Slf4j
@RequiredArgsConstructor
public class PaymentService {

    private final PaymentRespository paymentRespository;

    private final KafkaTemplate kafkaTemplate;


    @Value("${razorpay.key-id}")
    private String keyId;

    @Value("$(razorpay.key-secretKey)")
    private String keySecret;


    private  static final String PAYMENT_COMPLETED_TOPIC = "payment.completed";
    private  static final String PAYMENT_FAILED_TOPIC = "payment.failed";


    /*
    Creates RazorPay payment order

    FLOW :

        1. Create order in razorpay
        2. save Pay
        3. Return order details to frontend
        4. Frontend show Razorpay Checkout
        5. User Pays
        6. Razorpay calls webhook
        @param request
        @return
     */
    public PaymentOrderResponse createPaymentOrder  (
            CreatePaymentRequest createPaymentRequest
    ) throws RazorpayException  {
        log.info("Creating Payment order for account : {} amount:{}",
                createPaymentRequest.getAccountNumber(), createPaymentRequest.getAmount());


        RazorpayClient razorpayClient =   new RazorpayClient(keyId,keySecret);

        //Converted Amount
        int convertedAmt = createPaymentRequest.getAmount().multiply(BigDecimal.valueOf(100))
                .intValue();

        JSONObject orderRequest = new JSONObject();
        orderRequest.put("amount", convertedAmt);
        orderRequest.put("currency","USD/INR");
        orderRequest.put("receipt","rcpt_" + System.currentTimeMillis()
            + UUID.randomUUID().toString().replace("-","").substring(0,10)
        );


        Order razorpayOrder = razorpayClient.orders.create(orderRequest);

        log.info("RazorPay order created: {}", razorpayOrder.get("id").toString());


        //order
        //Save payment record
        Payment payment = new Payment();
        payment.setRazorpayOrderId(razorpayOrder.get("id".toString()));
        payment.setAccountNumber(createPaymentRequest.getAccountNumber());
        payment.setAmount(createPaymentRequest.getAmount());
        payment.setCurrency("USD/INR");
        payment.setStatus(PaymentStatus.CREATED);
        payment.setDescription(createPaymentRequest.getDescription());

        Payment savedPayment = paymentRespository.save(payment);

        return new PaymentOrderResponse(
                savedPayment.getId(),
                savedPayment.getRazorpayOrderId(),
                savedPayment.getAmount(),
                savedPayment.getCurrency(),
                "CREATED",
                keyId

        );
    }

    public void handleWebHook(Map<String, Object> payload){
        log.info("Received Razorpay webhook : {}", payload.get("event"));

        String event = (String) payload.get("event");

        if("payment.captured".equals(event)){
            handlePaymentSuccess(payload);
        }
        else if("payment.failed".equals(event)){
            handlePaymentFailed(payload);
        }
    }

    private void handlePaymentSuccess(Map<String, Object> payload){

        try{
            Map<String,Object> paymentData = extractPaymentData(payload);
            String orderId = (String) paymentData.get("order_id");
            String paymentId = (String) paymentData.get("id");

            Payment payment = paymentRespository.findByRazorpayOrderId(orderId)
                    .orElseThrow(()-> new RuntimeException("Payment not found for this OrderID : " + orderId));

            payment.setRazorpayPaymentId(paymentId);
            payment.setStatus(PaymentStatus.COMPLETED);
            paymentRespository.save(payment);

            //Publish Payment completed
            Map<String, Object> event = new HashMap<>();
            event.put("paymentId", payment.getId());
            event.put("accNo", payment.getAccountNumber());
            event.put("amount", payment.getAmount());
            event.put("RazorpayId", payment.getRazorpayPaymentId());

            kafkaTemplate.send(PAYMENT_COMPLETED_TOPIC,payment.getId(), event);
            log.info("Payment completed: {}", payment.getId());
        }
        catch (Exception e){
            log.error("Error handling payment success : {}", e.getMessage());
        }

    }


    private void handlePaymentFailed(Map<String,Object> payload){
        try {
            Map<String, Object> paymentData = extractPaymentData(payload);
            String orderId = (String) paymentData.get("order_id");

            Payment payment = paymentRespository.findByRazorpayOrderId(orderId)
                    .orElseThrow(() -> new RuntimeException("Payment not found for this OrderID : " + orderId));


            payment.setStatus(PaymentStatus.FAILED);
            payment.setFailureReason("Payment failure at razorpay");
            paymentRespository.save(payment);

            //Publish Payment completed
            Map<String, Object> event = new HashMap<>();
            event.put("accNo", payment.getAccountNumber());
            event.put("amount", payment.getAmount());
            event.put("reason", payment.getFailureReason());

            kafkaTemplate.send(PAYMENT_FAILED_TOPIC,payment.getId(), event);
            log.warn("Payment not completed: {}", payment.getId());

        }
        catch (Exception e){
            log.error("Error handling payment failed : {}", e.getMessage());
        }

    }

    private Map<String, Object> extractPaymentData(Map<String, Object> payload){

        Map<String, Object> paymentWrapper =(Map<String, Object>) payload.get("payment");

        return (Map<String, Object>) paymentWrapper.get("payload");


    }



















}
