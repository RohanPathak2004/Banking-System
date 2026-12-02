package com.banking.frauddetectionservice.service;


import com.banking.frauddetectionservice.client.AccountServiceClient;
import com.banking.frauddetectionservice.model.FraudCheckResult;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Service
@Slf4j
@RequiredArgsConstructor
public class FraudDetectionService {

    private final AccountServiceClient accountServiceClient;

    private final KafkaTemplate<String,Object> kafkaTemplate;
    private final RedisTemplate<String,String> redisTemplate;

    @Value("${fraud.max-transactions-per-minute}")
    private int maxTransactionPerMinute;

    @Value("${fraud.suspicious-amount-multiplier}")
    private double suspiciousAmountMultiplier;

    @Value("${fraud.max-balance-percentage}")
    private double maxBalancePercentage;

    private static final String VERIFICATION_REQUIRED_TOPIC = "verification.required";
    private static final String FRAUD_CHECK_CLEAN_RESULT_TOPIC = "fraud.check.clean";
    private static final String FRAUD_DETECTED_TOPIC = "fraud.detected";

    public void checkTransaction(Map<String, Object> payload) {
        String transactionId = (String)payload.get("transactionId");
        String accountNumber = (String)payload.get("senderAccountNumber");
        BigDecimal amount = new BigDecimal(payload.get("amount").toString());

        // Fetch real balance from Account Service
        BigDecimal senderBalance = accountServiceClient.getBalance(accountNumber);

        log.info("Checking transaction: {} account: {} amount: {} balance: {}",
                transactionId,accountNumber,amount,senderBalance);

        FraudCheckResult result = performFraudChecks(accountNumber, amount, senderBalance);

        if(result.isFraud()) {
            log.info("Suspicious activity detected - account: {} reason: {} - request OTP verification",
                    accountNumber,result.getReason());
            Map<String,Object> verificationEvent = new HashMap<>();
            verificationEvent.put("transactionId",transactionId);
            verificationEvent.put("accountNumber",accountNumber);
            verificationEvent.put("amount",amount);
            verificationEvent.put("reason",result.getReason());
            Map<String,Object> accountBlockingEvent = new HashMap<>();
            accountBlockingEvent.put("accountNumber",accountNumber);
            kafkaTemplate.send(FRAUD_DETECTED_TOPIC,accountNumber,accountBlockingEvent);
            kafkaTemplate.send(VERIFICATION_REQUIRED_TOPIC,transactionId,verificationEvent);
        }else {
            //Transaction is clean
            log.info("Transaction clean");
            Map<String,Object> transactionCleanEvent = new HashMap<>();
            transactionCleanEvent.put("transactionId",transactionId);
            transactionCleanEvent.put("isFraud",false);
            transactionCleanEvent.put("reason",null);
            kafkaTemplate.send(FRAUD_CHECK_CLEAN_RESULT_TOPIC,transactionId,transactionCleanEvent);

        }

    }

    private FraudCheckResult performFraudChecks(
            String accountNumber,
            BigDecimal amount,
            BigDecimal senderBalance) {

        // pattern number 1 - velocity check - (similar to rate limiting)
        if(isVelocityExceeded(accountNumber)) {
            return  new FraudCheckResult(true,
                    "To Many Transaction in 60 seconds - Velocity limit exceeded.");
        }

        // pattern number 2 - Amount Check
        if(isAmountSuspicious(accountNumber,amount)) {
            return new FraudCheckResult(true,
                    "Unusual transaction amount -  exceeds 3x your average.");
        }

        // pattern 3 - Balance Check
        if(senderBalance.compareTo(BigDecimal.ZERO) > 0 &&
        isBalanceCheckFailed(senderBalance,amount)) {
            return new FraudCheckResult(true,
                    "Transaction exceeds 90% of account balance");
        }


        return new FraudCheckResult(false,null);
    }

    private boolean isBalanceCheckFailed(BigDecimal senderBalance, BigDecimal amount) {
        BigDecimal maxAllowed = senderBalance.multiply(new BigDecimal(maxBalancePercentage));
        log.info("Balance check - amount: {} maxAllowed: {} suspicious: {}",
                amount,maxAllowed,amount.compareTo(maxAllowed));
        return amount.compareTo(maxAllowed) >0;
    }

    private boolean isAmountSuspicious(String accountNumber, BigDecimal amount) {
        String avgKey = "fraud:avg_amount"+accountNumber;
        String avgStr = redisTemplate.opsForValue().get(avgKey);
        if(avgStr == null) {
            redisTemplate.opsForValue().set(avgKey, amount.toString());
            return false;
        }

        BigDecimal avgAmount = new BigDecimal(avgStr);
        BigDecimal threshold = avgAmount.multiply(
                BigDecimal.valueOf(suspiciousAmountMultiplier));

        BigDecimal newAvg = (avgAmount.add(amount)).divide(BigDecimal.valueOf(2),2, RoundingMode.HALF_UP);

        redisTemplate.opsForValue().set(avgKey,newAvg.toString());

        log.info("Amount check - amount: {} threshold: {} suspicious: {}",
                amount,threshold,amount.compareTo(threshold)>0);

        return amount.compareTo(threshold) > 0 ;

    }

    private boolean isVelocityExceeded(String accountNumber) {
        String key = "fraud:velocity" + accountNumber;
        Long count = redisTemplate.opsForValue().increment(key);
        if(count!=null && count == 1){
            redisTemplate.expire(key,60, TimeUnit.SECONDS);
        }

        log.info("Velocity check - accountNumber: {} count: {}/{}",
                accountNumber,count,maxTransactionPerMinute);

        return count != null && count > maxTransactionPerMinute;
    }


}
