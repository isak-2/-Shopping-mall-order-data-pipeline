# Kafka + Redis 실시간 데이터 파이프라인

## 프로젝트 개요

Kafka 기반 실시간 데이터 스트리밍 파이프라인으로, **Redis 캐싱 (구매이력/미구매 분리 적재)** + **구매 성향 기반 주문 생성** + **등급 자동 갱신**을 통해 현실적인 이커머스 데이터를 생성합니다.

## 시스템 아키텍처

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│ PostgreSQL  │────▶│Cache-Worker │────▶│    Redis    │
│  (원본 DB)  │     │(분리적재50초)│     │ (1000건)    │
└─────────────┘     └─────────────┘     └──────┬──────┘
                                               │
      ┌────────────────────────────────────────┘
      ▼
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│  Producer   │────▶│   Kafka     │────▶│  Consumers  │
│(성향기반선택)│     │ (3 brokers) │     │(9 instances)│
└─────────────┘     └─────────────┘     └──────┬──────┘
                                               │
┌─────────────┐                                ▼
│Status Updater│                         ┌─────────────┐
│ (10분 배치) │                         │ PostgreSQL  │
└─────────────┘                         │   (저장)    │
                                        └─────────────┘
```

### 데이터 흐름
1. **Cache-Worker** → DB에서 구매이력/미구매 분리 적재로 1,000건씩 Redis로 캐싱 (50초마다)
2. **Producer** → Redis 캐시에서 구매 성향 기반 가중치 선택 → Kafka 발행 (DB 저장 X)
3. **Consumers** → Kafka에서 소비 → PostgreSQL에 저장
4. **Status Updater** → 10분마다 로그인 반영 + 등급 갱신 + 휴면 전환

---

## 문서 목차

> 각 링크를 클릭하면 해당 모듈 디렉토리에 위치한 상세 가이드로 이동합니다.

### Part 1. 시작하기

| # | 문서 | 위치 | 설명 |
|---|------|------|------|
| 1-1 | [Docker 배포 가이드](deploy/DOCKER_DEPLOYMENT_GUIDE.md) | `deploy/` | 21개 컨테이너 구성, Docker Compose 배포 상세 |
| 1-2 | [Python 개발/테스트 가이드](deploy/PYTHON_DEV_GUIDE.md) | `deploy/` | python-dev 컨테이너, REPL, 디버깅 환경 |

### Part 2. 데이터베이스

| # | 문서 | 위치 | 설명 |
|---|------|------|------|
| 2-1 | [DB 구조 & ORM 가이드](database/DB_README.md) | `database/` | 스키마 설계, SQLAlchemy 모델, 캐시 적재 구조, 등급 시스템 |

### Part 3. Kafka 시스템

| # | 문서 | 위치 | 설명 |
|---|------|------|------|
| 3-1 | [Kafka 클러스터 설정](kafka/KAFKA_SETUP_GUIDE.md) | `kafka/` | 3개 브로커, 토픽 생성, 파티션, 복제 팩터 |
| 3-2 | [Kafka Producer 가이드](kafka/KAFKA_PRODUCER_GUIDE.md) | `kafka/` | Redis 캐시 조회, 성향 기반 선택, Kafka 발행 |
| 3-3 | [Kafka Consumer 가이드](kafka/KAFKA_CONSUMER_GUIDE.md) | `kafka/` | 컨슈머 그룹, 역직렬화, PostgreSQL 저장 |
| 3-4 | [Kafka 코드 실수 방지 가이드](kafka/KAFKA_AUTOMATION_GUIDE.md) | `kafka/` | 타입 힌트, 데코레이터, Git Hook, 린터 자동 검증 |

### Part 4. 핵심 비즈니스 로직

| # | 문서 | 위치 | 설명 |
|---|------|------|------|
| 4-1 | [구매 성향 & 등급 갱신 시스템](collect/PROPENSITY_GRADE_GUIDE.md) | `collect/` | 성향 점수 공식, 시간대 변동, 등급 기준, API 레퍼런스 |
| 4-2 | [주문 생성 규칙](collect/ORDER_RULES_GUIDE.md) | `collect/` | 카테고리별 주문 빈도, 수량 옵션, 가중치 설정 |

### Part 5. 분석 & 성능

| # | 문서 | 위치 | 설명 |
|---|------|------|------|
| 5-1 | [과거 데이터 생성 가이드](scripts/HISTORICAL_DATA_GUIDE.md) | `scripts/` | 1년치 주문 데이터, 성향 기반 선택, 등급 갱신, Grafana 분석용 |

---

## 주요 특징

### Redis 캐싱 - 구매이력/미구매 분리 적재
- **50초마다** DB에서 1,000건의 유저/상품 데이터를 Redis로 캐싱
- **고객 분리 적재**: 구매이력 600명 (last_ordered_at ASC) + 미구매 400명 (created_at DESC)
- **상품 분리 적재**: 인기상품 700개 (order_count DESC) + 신상품 300개 (created_at DESC)
- **성능 향상**: DB 쿼리 98% 감소, 조회 속도 100배 향상

### 구매 성향 기반 주문 생성 (장바구니)
캐싱된 1,000명 전체에서 **성향 점수 가중치**로 고객을 선택하고, **장바구니(1~10개 상품)**를 한번에 구매합니다:
```
최종 점수 = 기본 점수(나이+성별+상태+마케팅+등급) × 시간대 변동 × 마케팅 부스트 × 생활 이벤트
```

### 고객 라이프사이클 (상태 + 등급)

모든 고객은 **DORMANT(휴면)** 에서 시작 → 주문 또는 캐시 적재(로그인) 시 **ACTIVE** 전환 → 6개월 비활동 시 다시 DORMANT:

```
[신규 가입] → DORMANT → (주문/로그인) → ACTIVE → (6개월 비활동) → DORMANT
```

| 등급 | 6개월 누적 금액 | 주문 횟수 |
|------|----------------|----------|
| VIP | 500만원 이상 | 30회 이상 |
| GOLD | 200만원 이상 | 15회 이상 |
| SILVER | 50만원 이상 | 5회 이상 |
| BRONZE | 기본 (조건 미달) | - |

- **실시간 시스템**: 10분마다 (로그인 추적 + 등급 + 휴면) 배치 갱신
- **로그인 추적**: cache_worker가 Redis Set에 SADD → status_updater가 10분마다 소비
- **1년치 스크립트**: 7일마다 갱신
- **느슨한 강등**: 한 번에 1단계씩만 (VIP→GOLD→SILVER→BRONZE)

### 데이터 생성 주기
| 데이터 | 간격 | 수량 |
|--------|------|------|
| 주문 | 3~5초 | 장바구니 1~10건 |
| 상품 | 6~8초 | 1개 |
| 고객 | S커브 감쇄 (초기 10명/10초 → 점진적 감소) | 가변 |

### 시나리오 시스템 (21가지 프리셋)
실행 중 `scenario_changer.py`로 실시간 시나리오 전환이 가능합니다:

```bash
# 별도 터미널 (또는 python-dev 컨테이너)에서 실행
python apps/seeders/scenario_changer.py
> 21   # 트래픽 폭증 (스트레스 테스트) 시작
> 0    # 기본 패턴으로 복귀
```

| 카테고리 | 시나리오 예시 | 특징 |
|----------|-------------|------|
| 성별/연령 특화 | 여성 대량 유입, MZ세대 트렌드 | 성별/연령 가중치 변경 |
| 시즌/이벤트 | 블랙프라이데이, 설날/추석 | 주문량 증가 + 카테고리 편중 |
| 카테고리 특화 | 뷰티 바이럴, 가전 빅세일 | 특정 카테고리 집중 |
| 트래픽 패턴 | 심야 소량, **트래픽 폭증(21번)** | 시스템 부하 테스트 |

- 1~20번: 타이머 기반 자동 종료 (권장 시간 후 기본 패턴 복귀)
- **21번 트래픽 폭증**: ~135 TPS (기본 대비 약 200~300배), 자동 종료 없이 수동 복귀 필요

---

## 빠른 시작

```bash
# 1. deploy 디렉토리로 이동
cd deploy

# 2. 빌드 및 실행
docker-compose build
docker-compose up -d

# 3. 로그 확인
docker-compose logs -f
```

### 개발 환경 (python-dev 포함)

```bash
# 개발 컨테이너 포함하여 시작
docker-compose --profile dev up -d

# 개발 컨테이너 접속
docker exec -it python_dev bash

# 컨테이너 내부에서 작업
python apps/seeders/initial_seeder.py
python tests/test_environment.py
```

### 과거 데이터 생성

```bash
# 1년치 과거 주문 데이터 생성 (Grafana 분석용)
python scripts/generate_historical_data.py
```

- 첫 7일: random_seed 기반 랜덤 풀
- 이후: 구매이력 600 + 미구매 400 분리 풀
- 7일마다 등급 갱신 (6개월 누적 기준)
- 구매 성향 기반 고객 선택

---

## 서비스 구성 (29개 컨테이너)

### 인프라 (8개)
- `postgres`: PostgreSQL 데이터베이스
- `kafka1`, `kafka2`, `kafka3`: Kafka 클러스터
- `kafka-ui`: Kafka 모니터링 UI
- `redis`: Redis 캐시 서버
- `grafana`: Grafana 대시보드
- `adminer`: DB 관리 UI

### 애플리케이션 (21개)
- `cache-worker`: Redis 캐시 갱신 (분리 적재) + 로그인 추적 (Redis Set)
- `redis-monitor`: Redis 실시간 모니터링
- `status-updater`: 고객 상태 갱신 (로그인 반영 + 등급 + 휴면, 10분)
- `producer`: 실시간 주문/상품 생성 (구매 성향 기반)
- `user-seeder`: 실시간 고객 생성 (S커브 감쇄)
- `initial-seeder`: 초기 데이터 생성 (유저 1만 + 상품 2만)
- `user-consumer-1/2/3`: 유저 컨슈머
- `product-consumer-1/2/3`: 상품 컨슈머
- `order-consumer-1/2/3`: 주문 컨슈머
- `dlq-consumer`: DLQ 실패 메시지 재처리
- `spark-master`: Spark Master (Web UI)
- `spark-streaming`: 실시간 분석 (Kafka → PostgreSQL)
- `jupyter`: Jupyter Notebook

---

## 주요 명령어

### 서비스 관리
```bash
docker-compose up -d          # 전체 시작
docker-compose down           # 전체 중지
docker-compose logs -f        # 로그 확인
docker-compose ps             # 서비스 상태 확인
```

### Redis 캐시 모니터링
```bash
# Redis Monitor 로그 확인 (실시간 캐시 상태)
docker logs -f redis_monitor

# 출력 예시:
# [11:45:35] [15/50s ######--------------] | MEM: 2.25M | OPS/s: 1 | HIT: 100.0% | CACHE: users=1000, products=1000 | 교체: 1회

# Cache Worker 로그 확인
docker logs -f cache_worker
```

### 등급 갱신 확인
```bash
# Status Updater 로그 확인
docker logs -f status_updater

# DB에서 등급 분포 확인
docker exec local_postgres psql -U postgres -d sesac_db -c "
  SELECT grade, COUNT(*) FROM users GROUP BY grade ORDER BY COUNT(*) DESC;"
```

### Kafka
```bash
# 토픽 목록 확인
docker-compose exec kafka1 kafka-topics --list --bootstrap-server localhost:9092

# 메시지 확인
docker-compose exec kafka1 kafka-console-consumer --bootstrap-server localhost:9092 --topic orders --from-beginning --max-messages 5

# Consumer Lag 확인
docker exec kafka1 kafka-consumer-groups \
  --bootstrap-server kafka1:29092 \
  --describe --group orders_group
```

### 데이터베이스
```bash
# Adminer 접속: http://localhost:8081 (postgres / password / sesac_db)

# PostgreSQL 직접 접속
docker-compose exec postgres psql -U postgres -d sesac_db

# 데이터 확인
SELECT COUNT(*) FROM users;
SELECT COUNT(*) FROM products;
SELECT COUNT(*) FROM orders;

# 등급별 분포
SELECT grade, COUNT(*) FROM users GROUP BY grade ORDER BY COUNT(*) DESC;
```

---

## 모니터링

### 웹 UI
| 서비스 | URL | 설명 |
|--------|-----|------|
| Kafka UI | http://localhost:8080 | Kafka 토픽/메시지 모니터링 |
| Adminer | http://localhost:8081 | PostgreSQL 관리 |
| Spark UI | http://localhost:8082 | Spark 작업 모니터링 |
| Grafana | http://localhost:3000 | 대시보드 (admin / admin) |
| Jupyter | http://localhost:8888 | 인터랙티브 분석 |

### CLI
```bash
# Redis 캐시 상태
docker logs -f redis_monitor

# Consumer Lag (LAG=0이면 실시간 처리 중)
docker exec kafka1 kafka-consumer-groups \
  --bootstrap-server kafka1:29092 \
  --describe --group orders_group

# DB 데이터 증가 확인
docker exec local_postgres psql -U postgres -d sesac_db -c "
  SELECT 'users' as table_name, COUNT(*) FROM users
  UNION ALL SELECT 'products', COUNT(*) FROM products
  UNION ALL SELECT 'orders', COUNT(*) FROM orders;"

# Consumer 로그
docker logs --tail 50 order_consumer_1
```

---

## 환경 설정

### Redis 캐시
```env
# docker-compose.yml의 cache-worker 환경변수
CACHE_REFRESH_INTERVAL: 50     # 캐시 갱신 주기 (초)
CACHE_BATCH_SIZE: 1000         # 캐시 배치 크기
```

### 운영 DB 전환
```env
# deploy/.env
DB_TYPE=production
POSTGRES_HOST=prod-db.example.com
POSTGRES_PASSWORD=secure_password
```

---

## 학습 경로

### 초보자
```
1. 빠른 시작 (이 문서의 "빠른 시작" 섹션)
   ↓
2. deploy/DOCKER_DEPLOYMENT_GUIDE.md (환경 구축)
   ↓
3. kafka/KAFKA_SETUP_GUIDE.md (Kafka 기본)
   ↓
4. kafka/KAFKA_PRODUCER_GUIDE.md (데이터 생성)
```

### 개발자
```
1. deploy/PYTHON_DEV_GUIDE.md (개발 환경)
   ↓
2. database/DB_README.md (DB 구조 + 캐시 적재 + 등급 시스템)
   ↓
3. collect/PROPENSITY_GRADE_GUIDE.md (구매 성향 & 등급)
   ↓
4. collect/ORDER_RULES_GUIDE.md (주문 규칙)
```

### 데이터 분석가
```
1. scripts/HISTORICAL_DATA_GUIDE.md (과거 데이터 생성)
   ↓
2. database/DB_README.md (DB 스키마 이해)
   ↓
3. Grafana 대시보드 분석
```

---

## 문제 해결

### 컨테이너 재시작
```bash
# 특정 서비스만
docker-compose restart producer
docker-compose restart cache-worker
docker-compose restart status-updater

# 전체 재시작
docker-compose restart
```

### Redis 캐시 문제
```bash
# Redis 상태 확인
docker exec local_redis redis-cli ping

# 캐시 데이터 확인
docker exec local_redis redis-cli hlen cache:users
docker exec local_redis redis-cli hlen cache:products

# Redis 재시작
docker-compose restart redis cache-worker
```

### 깨끗하게 재시작
```bash
# 모든 컨테이너 중지 및 삭제
docker-compose down

# 볼륨까지 삭제 (데이터 초기화)
docker-compose down -v

# 다시 시작
docker-compose build
docker-compose up -d
```

---

## 디렉토리 구조

```
.
├── deploy/                 # Docker 배포 파일
│   ├── docker-compose.yml  # 서비스 정의 (21개 컨테이너)
│   ├── Dockerfile          # Python 이미지
│   └── requirements.txt    # Python 의존성
├── apps/                   # 애플리케이션
│   ├── batch/              # 배치 작업
│   │   └── status_updater.py  # 상태 갱신 (로그인+등급+휴면, 10분)
│   ├── seeders/            # 데이터 생성
│   │   ├── realtime_generator.py      # 주문/상품 생성 (성향 기반)
│   │   └── realtime_generator_user.py # 고객 생성 (S커브 감쇄)
│   └── spark/              # Spark Streaming
│       └── streaming_analysis.py  # 실시간 분석 (Kafka → PostgreSQL)
├── kafka/                  # Kafka Producer/Consumer
│   ├── producer/           # Kafka Producer
│   ├── consumers/          # Consumers (user/product/order/dlq)
│   └── admin/              # Admin 유틸리티
├── cache/                  # Redis 캐시 모듈
│   ├── client.py           # Redis 클라이언트
│   ├── config.py           # 캐시 설정
│   ├── cache_worker.py     # 분리 적재 캐시 워커
│   └── redis_monitor.py    # 실시간 모니터링
├── database/               # 데이터베이스
│   ├── models.py           # SQLAlchemy 모델
│   └── crud.py             # CRUD 함수
├── collect/                # 데이터 생성기
│   ├── user_generator.py        # 고객 생성 (전원 BRONZE, DORMANT)
│   ├── product_generator.py     # 상품 생성 (베타분포 가격)
│   ├── order_generator.py       # 주문 생성 (장바구니 1~10개)
│   ├── purchase_propensity.py   # 구매 성향 점수 시스템
│   └── scenario_engine.py       # 21가지 시나리오 정의
└── scripts/                # 유틸리티 스크립트
    └── generate_historical_data.py  # 과거 1년치 데이터 생성
```
