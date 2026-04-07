# 실시간 결제 이벤트 파이프라인

## 프로젝트 개요
PG사(결제대행사) 도메인을 기반으로 구축한 실시간 데이터 파이프라인입니다.
결제 이벤트를 Kafka로 수집하고, Kafka Streams로 가공 및 정산 처리하여
PostgreSQL에 저장 후 Metabase로 시각화합니다.

## 아키텍처
```
[PaymentProducer]
 결제 이벤트 생성 (Java)
        ↓
[payment-events 토픽]
        ↓
[PaymentStreams]    [SettlementStreams]     [FraudDetectionStreams]
 실시간 데이터 가공      가맹점별 수수료 계산          1분 내 3회 이상 결제 감지
        ↓                      ↓                       ↓
[payment-stats]    [payment-settlement]         [fraud-alerts]
        ↓                      ↓                       ↓
[PaymentConsumer]  [SettlementConsumer]       [FraudAlertConsumer]
        ↓                      ↓                       ↓
                        [PostgreSQL]
                   결제 / 정산 / 이상거래 데이터 적재
                              ↓
                   [Metabase 대시보드] 📊
```

## 기술 스택
| 분류 | 기술 |
|---|---|
| Language | Java 17 |
| Message Queue | Apache Kafka 3.7.0 |
| Stream Processing | Kafka Streams |
| Database | PostgreSQL 16 |
| Connection Pool | HikariCP |
| Visualization | Metabase |
| Infra | Docker, Docker Compose |
| Build Tool | Gradle |

## 핵심 구현 내용

### 1. PaymentProducer
- 결제 이벤트(PaymentEvent)를 JSON 직렬화하여 Kafka 토픽으로 전송
- Kafka 3.7.0 기본값인 Producer 멱등성(enable.idempotence=true) 활용
- UUID 기반 paymentId로 이벤트 고유성 보장
- merchantId(가맹점 ID)로 가맹점 등급 구분 (SMALL / MEDIUM / LARGE)

### 2. PaymentStreams
- payment-events 토픽에서 실시간으로 이벤트 수신
- mapValues로 필요 필드만 추출 및 processed 필드 추가
- 가공된 데이터를 payment-stats 토픽으로 발행

### 3. SettlementStreams
- payment-events 토픽에서 SUCCESS 건만 필터링
- 가맹점 등급별 수수료율 적용하여 정산 금액 계산
    - SMALL: 0.5% / MEDIUM: 1.0% / LARGE: 1.5%
- 정산 데이터를 payment-settlement 토픽으로 발행

### 4. PaymentConsumer
- payment-stats 토픽 구독 및 메시지 수신
- 수동 offset commit으로 메시지 유실 방지
- DatabaseManager를 통해 PostgreSQL payment_stats 테이블에 저장

### 5. SettlementConsumer
- payment-settlement 토픽 구독 및 메시지 수신
- 수동 offset commit으로 메시지 유실 방지
- DatabaseManager를 통해 PostgreSQL payment_settlement 테이블에 저장

### 6. FraudAlertConsumer
- fraud-alerts 토픽 구독 및 메시지 수신
- 수동 offset commit으로 메시지 유실 방지
- epoch milliseconds → LocalDateTime 변환 후 PostgreSQL fraud_alerts 테이블에 저장

### 7. 멱등성 처리
- Producer: Kafka 기본 멱등성 설정 활용 (enable.idempotence=true)
- Consumer: 수동 offset commit으로 중복 처리 방지
- DB: ON CONFLICT DO NOTHING + paymentId UNIQUE 제약으로 중복 저장 방지


## 프로젝트 구조
```
payment-pipeline/
├── infra/
│   └── docker-compose.yml            # Kafka, PostgreSQL, Metabase
└── src/main/java/com/pipeline/
    ├── domain/
    │   └── PaymentEvent.java          # 결제 이벤트 모델
    ├── producer/
    │   └── PaymentProducer.java       # Kafka Producer
    ├── streams/
    │   ├── PaymentStreams.java        # 결제 데이터 가공 Streams
    │   ├── SettlementStreams.java     # 정산 데이터 계산 Streams
    │   └── FraudDetectionStreams.java # 이상거래 탐지 Streams (FDS)
    ├── consumer/
    │   ├── PaymentConsumer.java       # 결제 데이터 Consumer
    │   ├── SettlementConsumer.java    # 정산 데이터 Consumer
    │   └── FraudAlertConsumer.java   # 이상거래 알림 Consumer
    └── db/
        └── DatabaseManager.java      # PostgreSQL 연동 (HikariCP)
```

## 실행 방법

### 1. 인프라 실행
```bash
cd infra
docker compose up -d
```

### 2. Kafka 토픽 생성
```
docker exec -it kafka kafka-topics --create --topic payment-events --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker exec -it kafka kafka-topics --create --topic payment-stats --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker exec -it kafka kafka-topics --create --topic payment-settlement --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker exec -it kafka kafka-topics --create --topic fraud-alerts --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```


### 3. 실행 순서
```
1. FraudDetectionStreams  실행 (이상거래 탐지 대기)
2. PaymentStreams         실행 (결제 데이터 가공 대기)
3. SettlementStreams      실행 (정산 계산 대기)
4. FraudAlertConsumer    실행 (이상거래 DB 저장 대기)
5. PaymentConsumer       실행 (결제 DB 저장 대기)
6. SettlementConsumer    실행 (정산 DB 저장 대기)
7. PaymentProducer       실행 (이벤트 발행)
```

### 4. 대시보드 확인
```
http://localhost:3000
```

## DB 스키마

### payment_stats (결제 현황)
```sql
CREATE TABLE payment_stats (
    id          SERIAL PRIMARY KEY,
    payment_id  VARCHAR(36) UNIQUE NOT NULL,
    user_id     VARCHAR(50),
    amount      BIGINT,
    status      VARCHAR(10),
    processed   BOOLEAN,
    created_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

### payment_settlement (정산 현황)
```sql
CREATE TABLE payment_settlement (
    id              SERIAL PRIMARY KEY,
    payment_id      VARCHAR(36) UNIQUE NOT NULL,
    user_id         VARCHAR(50),
    merchant_id     VARCHAR(50),
    payment_amount  BIGINT,
    fee_rate        DECIMAL(5,2),
    fee_amount      BIGINT,
    settled_amount  BIGINT,
    status          VARCHAR(10),
    settled_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

### fraud_alerts (이상거래 탐지)
```sql
CREATE TABLE fraud_alerts (
    id           SERIAL PRIMARY KEY,
    user_id      VARCHAR(50),
    window_start TIMESTAMP,
    window_end   TIMESTAMP,
    count        BIGINT,
    total_amount BIGINT,
    detected_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

## 트러블슈팅

### Consumer offset commit 실패
- 원인: 디버깅 중 세션 타임아웃으로 Consumer 그룹 강제 탈퇴
- 해결: 수동 offset commit + enable.auto.commit=false 설정

### Metabase DB 충돌
- 원인: Metabase 내부 DB와 결제 DB가 같은 PostgreSQL 사용
- 해결: Metabase 전용 DB 분리 (metabase / payment)