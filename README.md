# 실시간 결제 이벤트 파이프라인

## 프로젝트 개요
PG사(결제대행사) 도메인을 기반으로 구축한 실시간 데이터 파이프라인입니다.
결제 이벤트를 Kafka로 수집하고, Kafka Streams로 가공하여 PostgreSQL에 저장 후 Metabase로 시각화합니다.

## 아키텍처
```
[PaymentProducer]
 결제 이벤트 생성 (Java)
        ↓
[payment-events 토픽]
        ↓
[PaymentStreams]
 실시간 데이터 가공
        ↓
[payment-stats 토픽]
        ↓
[PaymentConsumer]
 메시지 수신 및 저장
        ↓
[PostgreSQL]
 결제 데이터 적재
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

### 2. Kafka Streams (PaymentStreams)
- payment-events 토픽에서 실시간으로 이벤트 수신
- mapValues로 필요 필드만 추출 및 processed 필드 추가
- 가공된 데이터를 payment-stats 토픽으로 발행

### 3. PaymentConsumer
- payment-stats 토픽 구독 및 메시지 수신
- 수동 offset commit으로 메시지 유실 방지
- DatabaseManager를 통해 PostgreSQL에 저장

### 4. 멱등성 처리
- Producer: Kafka 기본 멱등성 설정 활용
- Consumer: ON CONFLICT DO NOTHING으로 중복 저장 방지
- paymentId UNIQUE 제약으로 DB 레벨 멱등성 보장

## 프로젝트 구조
```
payment-pipeline/
├── infra/
│   └── docker-compose.yml     # Kafka, PostgreSQL, Metabase
└── payment-pipeline/
    └── src/main/java/com/pipeline/
        ├── domain/
        │   └── PaymentEvent.java      # 결제 이벤트 모델
        ├── producer/
        │   └── PaymentProducer.java   # Kafka Producer
        ├── streams/
        │   └── PaymentStreams.java    # Kafka Streams
        ├── consumer/
        │   └── PaymentConsumer.java   # Kafka Consumer
        └── db/
            └── DatabaseManager.java  # PostgreSQL 연동
```

## 실행 방법

### 1. 인프라 실행
```bash
cd infra
docker compose up -d
```

### 2. 실행 순서
```
1. PaymentStreams  실행 (데이터 가공 대기)
2. PaymentConsumer 실행 (DB 저장 대기)
3. PaymentProducer 실행 (이벤트 발행)
```

### 3. 대시보드 확인
```
http://localhost:3000
```

## 트러블슈팅

### Consumer offset commit 실패
- 원인: 디버깅 중 세션 타임아웃으로 Consumer 그룹 강제 탈퇴
- 해결: 수동 offset commit + enable.auto.commit=false 설정

### Metabase DB 충돌
- 원인: Metabase 내부 DB와 결제 DB가 같은 PostgreSQL 사용
- 해결: Metabase 전용 DB 분리 (metabase / payment)