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

public class SettlementStreams {

    private static final String INPUT_TOPIC = "payment-events";
    private static final String OUTPUT_TOPIC = "payment-settlement";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final ObjectMapper mapper = new ObjectMapper();

    public static void main(String[] args) {

        Properties props = new Properties();

        // ─────────────────────────────────────
        // 1. Kafka Streams 설정
        // ─────────────────────────────────────
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "settlement-streams-app");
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

        KStream<String, String> paymentStream =
                builder.stream(INPUT_TOPIC, Consumed.with(Serdes.String(), Serdes.String()));

        // 2-2. 각 메시지를 가공해서 payment-stats 토픽으로 발행
        paymentStream
                // SUCCESS 건만 정산 (FAIL은 정산 안함)
                .filter((key, value)-> {
                    try {
                        // JSON 파싱
                        JsonNode event = mapper.readTree(value);
                        return "SUCCESS".equals(event.get("status").asText());
                    }catch (Exception e){
                        return false;
                    }
                })
                //수수료 계산
                .mapValues(value -> {
                    try {
                        JsonNode event = mapper.readTree(value);

                        String paymentId   = event.get("paymentId").asText();
                        String userId      = event.get("userId").asText();
                        String merchantId  = event.get("merchantId").asText();
                        long paymentAmount = event.get("amount").asLong();

                        // 가맹점 등급별 수수료율
                        double feeRate = switch (merchantId.split("-")[0]){
                            case "SMALL"  -> 0.5;   // 소형 0.5%
                            case "MEDIUM" -> 1.0;   // 중형 1.0%
                            case "LARGE"  -> 1.5;   // 대형 1.5%
                            default       -> 2.0;
                        };

                        long feeAmount = (long)(paymentAmount * feeRate / 100);
                        long settledAmount = paymentAmount - feeAmount;

                        // 정산 데이터 생성
                        ObjectNode settlement = mapper.createObjectNode();
                        settlement.put("paymentId",      paymentId);
                        settlement.put("userId",         userId);
                        settlement.put("merchantId",     merchantId);
                        settlement.put("paymentAmount",  paymentAmount);
                        settlement.put("feeRate",        feeRate);
                        settlement.put("feeAmount",      feeAmount);
                        settlement.put("settledAmount",  settledAmount);
                        settlement.put("status",         "SUCCESS");

                        System.out.println("정산 계산 | " + merchantId
                                + " | 결제금액: " + paymentAmount
                                + " | 수수료: " + feeAmount
                                + " | 정산금액: " + settledAmount);

                        return settlement.toString();

                    } catch (Exception e) {
                        System.err.println("정산 계산 오류 : " + e.getMessage());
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

        System.out.println("Settlement Streams 시작! payment-events → payment-settlement");
    }
}
