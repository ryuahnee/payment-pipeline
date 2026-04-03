package com.pipeline.streams;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;

import java.util.Properties;

public class PaymentStreams {

    private static final String INPUT_TOPIC = "payment-events";
    private static final String OUTPUT_TOPIC = "payment-stats";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final ObjectMapper mapper = new ObjectMapper();

    public static void main(String[] args) {

        Properties props = new Properties();

        // 이 Streams 애플리케이션의 고유 ID
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "payment-streams-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);

        // 기본 직렬화 방식 = String
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG,
                Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG,
                Serdes.String().getClass());

        // ─────────────────────────────────────
        // 2. 스트림 파이프라인 조립
        // ─────────────────────────────────────
        StreamsBuilder builder = new StreamsBuilder();

        // 2-1. payment-events 토픽에서 읽기
        // KStream = 계속 흘러오는 데이터 스트림
        KStream<String, String> paymentStream =
                builder.stream(INPUT_TOPIC, Consumed.with(Serdes.String(), Serdes.String()));

        // 2-2. 각 메시지를 가공해서 payment-stats 토픽으로 발행
        paymentStream
                // map = 각 메시지를 변환
                // record.value = JSON 문자열 {"paymentId":"...","status":"SUCCESS",...}
                .mapValues(value -> {
                    try {
                        // JSON 파싱
                        JsonNode event = mapper.readTree(value);

                        // 필요한 정보만 추출해서 새 JSON 생성
                        ObjectNode stats = mapper.createObjectNode();
                        stats.put("paymentId", event.get("paymentId").asText());
                        stats.put("userId",    event.get("userId").asText());
                        stats.put("amount",    event.get("amount").asLong());
                        stats.put("status",    event.get("status").asText());
                        stats.put("processed", true);  // 처리됐다는 표시 추가

                        return stats.toString();

                    } catch (Exception e) {
                        System.err.println("파싱 오류: " + e.getMessage());
                        return null;
                    }
                })
                // null 필터링 (파싱 실패한 메시지 제거)
                .filter((key, value) -> value != null)
                // payment-stats 토픽으로 발행
                .to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.String()));

        // ─────────────────────────────────────
        // 3. Streams 시작
        // ─────────────────────────────────────
        KafkaStreams streams = new KafkaStreams(builder.build(), props);

        // 종료 시 graceful shutdown
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));

        streams.start();

        System.out.println("Payment Streams 시작! payment-events → payment-stats");
    }
}