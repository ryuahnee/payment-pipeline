package com.pipeline.streams;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.*;

import java.time.Duration;
import java.util.Properties;

/**
 *  이상거래 탐지
 */
public class FraudDetectionStreams {
    private static final String INPUT_TOPIC = "payment-events";
    private static final String OUTPUT_TOPIC = "fraud-alerts";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final ObjectMapper mapper = new ObjectMapper();

    //이상 거래 기준
    private static final int FRAUD_THRESHOLD = 3;
    private static final int WINDOW_MINUTES  = 1;

    public static void main(String[] args) {

        Properties props = new Properties();

        // 이 Streams 애플리케이션의 고유 ID
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "fraud-detection-app");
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
        builder.stream(INPUT_TOPIC, Consumed.with(Serdes.String(), Serdes.String()))

        // SUCCESS 건만 탐지 대상
                .filter((key,value) -> {
                    try{
                        JsonNode event = mapper.readTree(value);
                        return "SUCCESS".equals(event.get("status").asText());
                    }catch (Exception e){
                        return false;
                    }
                })

                // userId를 key로 변경 (유저별로 그룹화하기 위해)
                .selectKey((key, value) -> {
                    try {
                        JsonNode event = mapper.readTree(value);
                        return event.get("userId").asText();
                    } catch (Exception e) {
                        return key;
                    }
                })
                // 1분 윈도우 안에서 userId별 건수 집계
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(WINDOW_MINUTES)))
                .count(Materialized.as("fraud-detection-store"))

                // KTable → KStream 변환
                .toStream()

                // 3번 이상인 것만 필터링
                .filter((windowedKey, count) -> count >= FRAUD_THRESHOLD)

                // fraud alert 메시지 생성
                .mapValues((windowedKey, count) -> {
                    try {
                        String userId = windowedKey.key();

                        ObjectNode alert = mapper.createObjectNode();
                        alert.put("userId",      userId);
                        alert.put("count",       count);
                        alert.put("windowStart", windowedKey.window().start());
                        alert.put("windowEnd",   windowedKey.window().end());
                        alert.put("alertType",   "FREQUENT_PAYMENT");

                        System.out.println("🚨 이상거래 감지! | userId: " + userId
                                + " | 1분간 결제 건수: " + count);

                        return alert.toString();

                    } catch (Exception e) {
                        return null;
                    }
                })

                // null 필터링
                .filter((key, value) -> value != null)

                // userId를 key로 해서 fraud-alerts 토픽으로 발행
                .map((windowedKey, value) ->
                        new org.apache.kafka.streams.KeyValue<>(windowedKey.key(), value))
                .to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.String()));

        // ─────────────────────────────────────
        // 3. Streams 시작
        // ─────────────────────────────────────
        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();

        System.out.println("FraudDetection Streams 시작! 1분간 3회 이상 결제 감지 중...");
    }
}