# DLQ (Dead Letter Queue) 처리 가이드

## 개요

DLQ는 Kafka Consumer가 처리에 실패한 메시지를 별도 토픽에 보관하고, 이후 재처리하는 메커니즘입니다.

## 아키텍처

```
[Producer] → [users/products/orders 토픽]
                       ↓
              [Consumer (3개씩)]
                  ↓ 성공        ↓ 3회 실패
              [PostgreSQL]   [*.dlq 토픽]
                                ↓
                         [DLQ Consumer]
                       ↓ 성공         ↓ 영구 실패
                  [PostgreSQL]   [로그 파일 기록]
```

## DLQ 메시지 흐름

### 1단계: 원본 Consumer 실패 → DLQ 전송

`KafkaConsumerBase`가 메시지 처리 시 최대 3회 재시도 후 실패하면 DLQ 토픽으로 전송합니다.

| 원본 토픽 | DLQ 토픽 | Consumer 그룹 |
|-----------|----------|--------------|
| `users` | `users.dlq` | `users_group` |
| `products` | `products.dlq` | `products_group` |
| `orders` | `orders.dlq` | `orders_group` |

**재시도 정책:**
- 최대 3회 시도
- 점진적 대기: `0.5초 × 시도횟수` (0.5s, 1.0s, 1.5s)
- 3회 모두 실패 시 DLQ 전송 후 오프셋 커밋

### 2단계: DLQ Consumer 재처리

`DLQConsumer`가 3개 DLQ 토픽을 모두 구독하여 재처리합니다.

- **컨슈머 그룹**: `dlq_group` (원본 컨슈머 그룹과 분리)
- **구독 토픽**: `users.dlq`, `products.dlq`, `orders.dlq`
- **라우팅**: `original_topic` 필드 기반으로 적절한 핸들러에 전달

## DLQ 메시지 포맷

`KafkaConsumerBase.send_to_dlq()`가 생성하는 DLQ envelope:

```json
{
  "original_topic": "orders",
  "original_partition": 2,
  "original_offset": 1542,
  "original_key": "ORD_20260210_001",
  "original_value": "{\"event_type\": \"order_created\", \"order\": {...}}",
  "error": "could not connect to server",
  "error_type": "OperationalError",
  "retry_count": 3,
  "consumer_id": "order_consumer_2",
  "timestamp": "2026-02-10T14:30:00"
}
```

| 필드 | 설명 |
|------|------|
| `original_topic` | 원본 토픽명 (핸들러 라우팅에 사용) |
| `original_value` | 원본 메시지 JSON 문자열 |
| `error` | 실패 원인 메시지 |
| `error_type` | 예외 클래스명 (에러 분류에 사용) |
| `retry_count` | 원본 Consumer에서의 재시도 횟수 |

## 에러 분류

DLQ Consumer는 재처리 시 발생하는 에러를 두 가지로 분류합니다.

### 일시적 에러 (Transient) - 재시도

일시적인 인프라 문제로, 시간이 지나면 해결될 가능성이 높은 에러입니다.

| 에러 타입 | 원인 |
|-----------|------|
| `OperationalError` | DB 연결 끊김, 락 타임아웃 |
| `TimeoutError` | DB 쿼리 타임아웃 |
| `ConnectionError` | 네트워크 일시 장애 |
| `DatabaseError` | DB 일시적 오류 |

**처리 방식**: 오프셋 커밋하지 않음 → 5초 대기 후 Kafka가 재전달

### 영구적 에러 (Permanent) - 스킵

데이터 자체의 문제로 재시도해도 해결되지 않는 에러입니다.

| 에러 타입 | 원인 |
|-----------|------|
| `IntegrityError` | 무결성 제약 위반 |
| `KeyError` | 필수 필드 누락 |
| `ValueError` | 잘못된 데이터 형식 |
| `JSONDecodeError` | JSON 파싱 불가 |
| 기타 | 위 일시적 에러 외 모든 에러 |

**처리 방식**: `/var/log/dlq_permanent_failures.log`에 기록 → 오프셋 커밋 (스킵)

## DLQ Consumer 무한루프 방지

DLQ Consumer는 `KafkaConsumerBase`를 사용하지 않고 `confluent_kafka.Consumer`를 직접 사용합니다.

```
# 만약 KafkaConsumerBase를 사용한다면:
DLQ 토픽 → DLQ Consumer 실패 → 다시 DLQ로 전송 → 무한루프!

# 현재 구현:
DLQ 토픽 → DLQ Consumer 실패 → 일시적이면 재전달, 영구적이면 로그 기록 후 스킵
```

## Docker 서비스 구성

```yaml
# deploy/docker-compose.yml
dlq-consumer:
  container_name: dlq_consumer
  command: python kafka/consumers/dlq_consumer.py
  KAFKA_ENABLED: "false"  # 재처리 시 Kafka 재발행 방지
  restart: always
```

- `KAFKA_ENABLED: "false"` — DLQ Consumer가 메시지를 DB에 저장할 때 Kafka로 재발행하지 않도록 설정
- 1개 인스턴스로 운영 (DLQ 메시지는 소량이므로 충분)

## 운영

### 시작

Docker Compose로 자동 시작됩니다:
```bash
docker compose -f deploy/docker-compose.yml up -d dlq-consumer
```

### 모니터링

DLQ Consumer 로그 확인:
```bash
docker logs -f dlq_consumer
```

DLQ 토픽 메시지 확인 (Kafka UI):
- http://localhost:8080 접속
- Topics → `users.dlq` / `products.dlq` / `orders.dlq` 선택

영구 실패 로그 확인:
```bash
docker exec dlq_consumer cat /var/log/dlq_permanent_failures.log
```

### 통계

DLQ Consumer는 100건 처리마다 통계를 출력합니다:
```
[DLQ 통계] 재처리: 95건 | 영구실패: 3건 | 일시재시도: 2건
```

## 트러블슈팅

### DLQ 메시지가 계속 쌓이는 경우

1. DLQ Consumer 로그에서 에러 패턴 확인
2. 일시적 에러가 반복되면 → PostgreSQL/네트워크 상태 점검
3. 영구 실패가 많으면 → `dlq_permanent_failures.log`에서 원인 분석

### DLQ Consumer가 재시작을 반복하는 경우

1. PostgreSQL 연결 상태 확인
2. Kafka 브로커 상태 확인
3. `docker logs dlq_consumer`에서 에러 메시지 확인

### 수동 재처리가 필요한 경우

영구 실패한 메시지를 수동으로 재처리하려면:
1. `dlq_permanent_failures.log`에서 실패 메시지 확인
2. 원인 수정 후 원본 데이터를 직접 DB에 입력하거나
3. 원본 토픽에 메시지를 다시 발행
