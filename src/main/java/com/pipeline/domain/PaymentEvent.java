package com.pipeline.domain;

import java.time.LocalDateTime;


/**
 * 결제 이벤트 데이터 클래스
 */
public class PaymentEvent {

    private String paymentId;      // 결제 ID
    private String userId;         // 유저 ID
    private long amount;           // 결제 금액
    private String status;         // SUCCESS / FAIL
    private LocalDateTime eventTime; // 결제 시각

    public PaymentEvent() {
    }

    public PaymentEvent(String paymentId, String userId, long amount, String status) {
        this.paymentId = paymentId;
        this.userId = userId;
        this.amount = amount;
        this.status = status;
        this.eventTime = LocalDateTime.now();
    }


    public String getPaymentId() {
        return paymentId;
    }

    public String getUserId() {
        return userId;
    }

    public long getAmount() {
        return amount;
    }

    public String getStatus() {
        return status;
    }

    public LocalDateTime getEventTime() {
        return eventTime;
    }

    @Override
    public String toString() {
        return "PaymentEvent{" +
                "paymentId='" + paymentId + '\'' +
                ", userId='" + userId + '\'' +
                ", amount=" + amount +
                ", status='" + status + '\'' +
                ", eventTime=" + eventTime +
                '}';
    }
}
