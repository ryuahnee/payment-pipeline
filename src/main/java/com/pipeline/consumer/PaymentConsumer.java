package com.pipeline.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.pipeline.db.DatabaseManager;
import com.pipeline.domain.PaymentEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

public class PaymentConsumer {

    private static final String TOPIC = "payment-stats";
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

            System.out.println("Consumer 시작! payment-stats → PostgreSQL");


            while (true) {
                // Kafka에서 메시지 가져오기
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));

                if (records.isEmpty()) {
                    System.out.println("새 메시지 없음. 대기중...");
                    continue;
                }

                for (ConsumerRecord<String, String> record : records) {
                    // JSON 파싱
                    JsonNode event = mapper.readTree(record.value());

                    String paymentId = event.get("paymentId").asText();
                    String userId    = event.get("userId").asText();
                    long   amount    = event.get("amount").asLong();
                    String status    = event.get("status").asText();
                    boolean processed = event.get("processed").asBoolean();

                    //DB 저장
                    DatabaseManager.savePaymentStat(
                            paymentId,
                            userId,
                            amount,
                            status,
                            processed
                    );

                }

                consumer.commitSync();
            }
        }finally {
            // 앱 종료 시 DB 연결 풀 닫기
            DatabaseManager.close();
        }
    }
}