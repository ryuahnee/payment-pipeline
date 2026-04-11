package com.pipeline.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.pipeline.db.DatabaseManager;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;
import java.util.Properties;

public class FraudAlertConsumer {

    private static final String TOPIC = "fraud-alerts";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String GROUP_ID = "fraud-alerts-consumer-group";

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

            System.out.println("FraudAlerts Consumer 시작! fraud-alerts → PostgreSQL");

            while (true) {
                // Kafka에서 메시지 가져오기
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));

                if (records.isEmpty()) {
                    System.out.println("새 메시지 없음. 대기중...");
                    continue;
                }

                for (ConsumerRecord<String, String> record : records) {
                    // JSON 파싱
                    JsonNode alert = mapper.readTree(record.value());

                    String userId = alert.get("userId").asText();
                    long count = alert.get("count").asLong();
                    long totalAmount = alert.has("totalAmount") ? alert.get("totalAmount").asLong() : 0L;

                    // epoch milliseconds → LocalDateTime 변환
                    LocalDateTime windowStart = LocalDateTime.ofInstant(
                            Instant.ofEpochMilli(alert.get("windowStart").asLong()),
                            ZoneId.systemDefault());
                    LocalDateTime windowEnd = LocalDateTime.ofInstant(
                            Instant.ofEpochMilli(alert.get("windowEnd").asLong()),
                            ZoneId.systemDefault());

                    //DB 저장
                    DatabaseManager.saveFraudAlert(
                            userId, windowStart, windowEnd, count, totalAmount);


                }
                consumer.commitSync();
            }
        }finally {
            // 앱 종료 시 DB 연결 풀 닫기
            DatabaseManager.close();
        }
    }
}
