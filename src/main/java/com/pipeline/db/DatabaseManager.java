package com.pipeline.db;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.LocalDateTime;

public class DatabaseManager {

    private static Logger log = LoggerFactory.getLogger(DatabaseManager.class);


    private static final HikariDataSource dataSource;

    static {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:postgresql://localhost:5432/payment");
        config.setUsername("admin");
        config.setPassword("admin1234");

        config.setMaximumPoolSize(10);
        config.setMinimumIdle(2);
        config.setPoolName("PaymentPool");

        dataSource = new HikariDataSource(config);
        log.info("DB 연결 풀 초기화 완료");
    }

    public static void savePaymentStat(
            String paymentId,
            String userId,
            long amount,
            String status,
            boolean processed) {

        // ON CONFLICT DO NOTHING = 중복 paymentId 들어오면 무시 (멱등성!)
        String sql = """
                INSERT INTO payment_stats
                    (payment_id, user_id, amount, status, processed)
                VALUES
                    (?, ?, ?, ?, ?)
                ON CONFLICT (payment_id) DO NOTHING
                """;

        try(Connection conn = dataSource.getConnection();
            PreparedStatement stmt = conn.prepareStatement(sql)) {

            stmt.setString(1,paymentId);
            stmt.setString(2,userId);
            stmt.setLong(3,amount);
            stmt.setString(4,status);
            stmt.setBoolean(5,processed);

            int rows = stmt.executeUpdate();

            if(rows > 0){
                log.info("DB 저장 ✅ | " + paymentId + " | " + status);
            }else {
                log.error("DB중복 무시 | " + paymentId);
            }

        } catch (SQLException e){
            log.error("DB 저장실패 ❌ | " + e.getMessage());
        }
    }

    public static void saveSettlement(
            String paymentId,
            String userId,
            String merchantId,
            long paymentAmount,
            double feeRate,
            long feeAmount,
            long settledAmount,
            String status) {

        // ON CONFLICT DO NOTHING = 중복 paymentId 들어오면 무시 (멱등성!)
        String sql = """
            INSERT INTO payment_settlement
                (payment_id, user_id, merchant_id,
                 payment_amount, fee_rate, fee_amount,
                 settled_amount, status)
            VALUES
                (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (payment_id) DO NOTHING
            """;

        try(Connection conn = dataSource.getConnection();
            PreparedStatement stmt = conn.prepareStatement(sql)) {

            stmt.setString(1, paymentId);
            stmt.setString(2, userId);
            stmt.setString(3, merchantId);
            stmt.setLong(4, paymentAmount);
            stmt.setDouble(5, feeRate);
            stmt.setLong(6, feeAmount);
            stmt.setLong(7, settledAmount);
            stmt.setString(8, status);

            int rows = stmt.executeUpdate();

            if(rows > 0){
                log.info("DB 정산데이터 저장 ✅ | " + paymentId + " | " + status);
            }else {
                log.error("DB중복 무시 | " + paymentId);
            }

        } catch (SQLException e){
            log.error("DB 정산데이터 저장실패 ❌ | " + e.getMessage());
        }
    }

    // ─────────────────────────────────────
// 5. 이상거래 알림 저장
// ─────────────────────────────────────
    public static void saveFraudAlert(
            String userId,
            LocalDateTime windowStart,
            LocalDateTime windowEnd,
            long count,
            long totalAmount) {

        String sql = """
            INSERT INTO fraud_alerts
                (user_id, window_start, window_end, count, total_amount)
            VALUES
                (?, ?, ?, ?, ?)
            """;

        try (Connection conn = dataSource.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {

            stmt.setString(1, userId);
            stmt.setTimestamp(2, java.sql.Timestamp.valueOf(windowStart));
            stmt.setTimestamp(3, java.sql.Timestamp.valueOf(windowEnd));
            stmt.setLong(4, count);
            stmt.setLong(5, totalAmount);

            int rows = stmt.executeUpdate();

            if (rows > 0) {
                log.info("🚨 이상거래 저장 ✅ | userId: " + userId + " | 건수: " + count);
            }

        } catch (SQLException e) {
            log.error("이상거래 저장 실패 ❌ | " + e.getMessage());
        }
    }

    public static void close(){
        if(dataSource != null){
            dataSource.close();
            log.info("DB연결 풀 종료");
        }
    }

}
