package com.pipeline.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.pipeline.domain.PaymentEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

public class PaymentConsumer {

    private static final String TOPIC = "payment-events";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String GROUP_ID = "payment-consumer-group";

    public static void main(String[] args) throws JsonProcessingException {

        // 1. Kafka Consumer 설정
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        // 처음부터 읽기
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // 2. JSON 변환기
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());

        // 3. Consumer 생성 및 메시지 수신
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {

            // 토픽 구독
            consumer.subscribe(List.of(TOPIC));

            System.out.println("Consumer 시작! 메시지 대기중...");

            int totalCount = 0;
            long totalAmount = 0L;
            int successCount = 0;
            int failCount = 0;

            while (true) {
                // Kafka에서 메시지 가져오기
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));

                if (records.isEmpty()) {
                    System.out.println("새 메시지 없음. 대기중...");
                    continue;
                }

                for (ConsumerRecord<String, String> record : records) {
                    // JSON → PaymentEvent 변환
                    PaymentEvent event = mapper.readValue(record.value(), PaymentEvent.class);

                    totalCount++;
                    totalAmount += event.getAmount();

                    if ("SUCCESS".equals(event.getStatus())) {
                        successCount++;
                    } else {
                        failCount++;
                    }

                    System.out.println("수신 ✅ | offset: " + record.offset()
                            + " | userId: " + event.getUserId()
                            + " | amount: " + event.getAmount()
                            + " | status: " + event.getStatus());
                }

                // 집계 출력
                System.out.println("─────────────────────────────────");
                System.out.println("총 건수: " + totalCount);
                System.out.println("성공: " + successCount + " | 실패: " + failCount);
                System.out.println("총 결제금액: " + totalAmount + "원");
                System.out.println("─────────────────────────────────");
            }
        }
    }
}