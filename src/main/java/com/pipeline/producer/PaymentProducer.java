package com.pipeline.producer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.pipeline.domain.PaymentEvent;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.Properties;
import java.util.UUID;
import java.util.random.RandomGenerator;

/**
 * Kafka에 메시지 전송
 */
public class PaymentProducer {

    private static final String TOPIC = "payment-events";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";

    public static void main(String[] args) throws JsonProcessingException {
        // 1. Kafka Producer 설정
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringSerializer");

        // 2. JSON 변환기
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());

        // 3. Producer 생성 및 메시지 전송
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {

            RandomGenerator random = RandomGenerator.getDefault();
            String[] statuses = {"SUCCESS", "FAIL"};

            // 가맹점 등급 설정
            String[] merchants = {
                    "SMALL-001",   // 소형 가맹점
                    "MEDIUM-001",  // 중형 가맹점
                    "LARGE-001"    // 대형 가맹점
            };

            for (int i = 0; i < 10; i++) {
                // 결제 이벤트 생성
                PaymentEvent event = new PaymentEvent(
                        UUID.randomUUID().toString(),
                        "user-" + random.nextInt(100),
                        merchants[random.nextInt(3)],
                        random.nextLong(1000, 100000),
                        statuses[random.nextInt(2)]
                );

                // JSON 변환
                String json = mapper.writeValueAsString(event);

                // Kafka 전송
                ProducerRecord<String, String> record =
                        new ProducerRecord<>(TOPIC, event.getPaymentId(), json);

                producer.send(record, (metadata, exception) -> {
                    if (exception == null) {
                        System.out.println("전송 성공 ✅ | offset: " + metadata.offset()
                                + " | " + event.getUserId()
                                + " | " + event.getStatus()
                        );
                    } else {
                        System.out.println("전송 실패 ❌ | " + exception.getMessage());
                    }
                });

                Thread.sleep(500); // 0.5초 간격으로 전송
            }
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }

        System.out.println("전송 완료!");
    }
}
