package com.pipeline.spark;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import static org.apache.spark.sql.functions.*;

public class PaymentSparkStreaming {

    private static final String KAFKA_BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String INPUT_TOPIC = "payment-events";
    private static final String JDBC_URL = "jdbc:postgresql://localhost:5432/payment";

    public static void main(String[] args) throws Exception {

        // ─────────────────────────────────────
        // 1. SparkSession 생성
        // ─────────────────────────────────────
        SparkSession spark = SparkSession.builder()
                .appName("PaymentSparkStreaming")
                .master("local[*]")   // 로컬 모드 (모든 CPU 코어 사용)
                .config("spark.sql.shuffle.partitions", "2")
                .getOrCreate();

        // 로그 레벨 줄이기 (INFO 너무 많이 나와서)
        spark.sparkContext().setLogLevel("WARN");

        // ─────────────────────────────────────
        // 2. JSON 스키마 정의
        // ─────────────────────────────────────
        StructType schema = new StructType()
                .add("paymentId",  DataTypes.StringType)
                .add("userId",     DataTypes.StringType)
                .add("merchantId", DataTypes.StringType)
                .add("amount",     DataTypes.LongType)
                .add("status",     DataTypes.StringType)
                .add("eventTime",  DataTypes.StringType);

        // ─────────────────────────────────────
        // 3. Kafka에서 스트림 읽기
        // ─────────────────────────────────────
        Dataset<Row> kafkaStream = spark.readStream()
                .format("kafka")
                .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
                .option("subscribe", INPUT_TOPIC)
                .option("startingOffsets", "latest")
                .load();

        // ─────────────────────────────────────
        // 4. JSON 파싱 및 가공
        // ─────────────────────────────────────
        Dataset<Row> payments = kafkaStream
                // Kafka value는 binary → String 변환
                .select(col("value").cast("string").alias("json"))
                // JSON 파싱
                .select(from_json(col("json"), schema).alias("data"))
                // 필드 펼치기
                .select("data.*")
                // SUCCESS만 필터링
                .filter(col("status").equalTo("SUCCESS"));

        // ─────────────────────────────────────
        // 5. 콘솔 출력 (확인용)
        // ─────────────────────────────────────
        StreamingQuery consoleQuery = payments.writeStream()
                .format("console")
                .outputMode("append")
                .option("truncate", false)
                .trigger(Trigger.ProcessingTime("5 seconds"))  // 5초 동안 쌓인 데이터 처리
                .start();

        System.ouft.println("Payment Spark Streaming 시작! payment-events 수신 중...");

        // 스트리밍 종료될 때까지 대기
        consoleQuery.awaitTermination();
    }
}