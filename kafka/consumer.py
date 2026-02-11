"""Kafka Consumer Base Class with JSON Deserializer and DLQ support"""

import json
import time
import logging
from typing import Callable, Optional
from confluent_kafka import Consumer, Producer, KafkaException, KafkaError
from kafka.config import KAFKA_BOOTSTRAP_SERVERS

# 로깅 설정
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class KafkaConsumerBase:
    """카프카 컨슈머 베이스 클래스 (DLQ 지원)"""

    def __init__(
        self,
        group_id: str,
        topics: list,
        message_handler: Callable,
        consumer_id: Optional[str] = None,
        dlq_topic: Optional[str] = None,
        max_retries: int = 3,
    ):
        """
        Args:
            group_id: 컨슈머 그룹 ID (예: users_group)
            topics: 구독할 토픽 리스트 (예: ['users'])
            message_handler: 메시지 처리 함수 (dict를 받아서 처리)
            consumer_id: 컨슈머 고유 ID (로깅용)
            dlq_topic: DLQ 토픽명 (예: 'users.dlq') - None이면 DLQ 비활성화
            max_retries: 최대 재시도 횟수 (기본 3회)
        """
        self.group_id = group_id
        self.topics = topics
        self.message_handler = message_handler
        self.consumer_id = consumer_id or group_id
        self.running = True
        self.dlq_topic = dlq_topic
        self.max_retries = max_retries

        # DLQ Producer (지연 초기화)
        self._dlq_producer = None

        # 컨슈머 설정
        self.config = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'group.id': group_id,
            'client.id': self.consumer_id,

            # 자동 오프셋 커밋 비활성화 (수동 관리)
            'enable.auto.commit': False,
            'auto.offset.reset': 'earliest',  # 처음부터 읽기

            # 세션 타임아웃
            'session.timeout.ms': 30000,  # 30초
            'heartbeat.interval.ms': 10000,  # 10초
        }

        # 컨슈머 생성
        self.consumer = Consumer(self.config)
        self.consumer.subscribe(topics)

        logger.info(f"[{self.consumer_id}] 컨슈머 초기화 완료")
        logger.info(f"[{self.consumer_id}] 그룹 ID: {group_id}")
        logger.info(f"[{self.consumer_id}] 구독 토픽: {topics}")
        if dlq_topic:
            logger.info(f"[{self.consumer_id}] DLQ 토픽: {dlq_topic} (max_retries={max_retries})")

    @property
    def dlq_producer(self) -> Optional[Producer]:
        """DLQ Producer 지연 초기화"""
        if self.dlq_topic and self._dlq_producer is None:
            self._dlq_producer = Producer({
                'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
                'client.id': f'{self.consumer_id}-dlq-producer',
                'acks': 'all',
                'enable.idempotence': True,
            })
        return self._dlq_producer

    def deserialize_message(self, message) -> dict:
        """메시지를 JSON으로 역직렬화"""
        try:
            value = message.value().decode('utf-8')
            return json.loads(value)
        except json.JSONDecodeError as e:
            logger.error(f"[{self.consumer_id}] JSON 역직렬화 실패: {e}")
            logger.error(f"[{self.consumer_id}] 원본 메시지: {message.value()}")
            raise
        except Exception as e:
            logger.error(f"[{self.consumer_id}] 메시지 디코딩 실패: {e}")
            raise

    def send_to_dlq(self, message, error: Exception, retry_count: int):
        """실패한 메시지를 DLQ 토픽으로 전송"""
        if not self.dlq_topic or not self.dlq_producer:
            return

        try:
            dlq_message = {
                'original_topic': message.topic(),
                'original_partition': message.partition(),
                'original_offset': message.offset(),
                'original_key': message.key().decode('utf-8') if message.key() else None,
                'original_value': message.value().decode('utf-8') if message.value() else None,
                'error': str(error),
                'error_type': type(error).__name__,
                'retry_count': retry_count,
                'consumer_id': self.consumer_id,
                'timestamp': time.strftime('%Y-%m-%dT%H:%M:%S'),
            }

            self.dlq_producer.produce(
                topic=self.dlq_topic,
                key=message.key(),
                value=json.dumps(dlq_message, ensure_ascii=False).encode('utf-8'),
                callback=self._dlq_delivery_callback,
            )
            self.dlq_producer.flush(timeout=5)

            logger.warning(
                f"[{self.consumer_id}] DLQ 전송 완료 → {self.dlq_topic} "
                f"(원본 오프셋: {message.offset()}, 에러: {error})"
            )

        except Exception as dlq_err:
            logger.error(
                f"[{self.consumer_id}] DLQ 전송 실패 - {dlq_err} "
                f"(원본 에러: {error})"
            )

    def _dlq_delivery_callback(self, err, msg):
        """DLQ 메시지 전송 콜백"""
        if err:
            logger.error(f"[{self.consumer_id}] DLQ delivery failed: {err}")

    def process_message(self, message):
        """메시지 처리 (재시도 + DLQ 지원)"""
        last_error = None

        for attempt in range(1, self.max_retries + 1):
            try:
                # 1. 역직렬화
                data = self.deserialize_message(message)

                # 2. 메시지 핸들러 호출 (DB 저장 등)
                self.message_handler(data)

                # 3. 오프셋 커밋 (성공 시)
                self.consumer.commit(message=message)

                # 4. 로깅
                logger.debug(
                    f"[{self.consumer_id}] 메시지 처리 완료 - "
                    f"토픽: {message.topic()}, "
                    f"파티션: {message.partition()}, "
                    f"오프셋: {message.offset()}"
                )
                return  # 성공

            except Exception as e:
                last_error = e
                if attempt < self.max_retries:
                    logger.warning(
                        f"[{self.consumer_id}] 처리 실패 (시도 {attempt}/{self.max_retries}) - "
                        f"오프셋: {message.offset()}, 에러: {e}"
                    )
                    time.sleep(0.5 * attempt)  # 점진적 대기

        # 모든 재시도 실패 → DLQ 전송
        logger.error(
            f"[{self.consumer_id}] 최종 실패 ({self.max_retries}회 소진) - "
            f"토픽: {message.topic()}, 오프셋: {message.offset()}, 에러: {last_error}"
        )

        self.send_to_dlq(message, last_error, self.max_retries)

        # DLQ 전송 후 오프셋 커밋 (무한 재처리 방지)
        self.consumer.commit(message=message)

    def start(self):
        """컨슈머 시작 (무한 루프)"""
        logger.info(f"[{self.consumer_id}] 컨슈머 시작...")

        try:
            while self.running:
                # 메시지 폴링 (타임아웃 1초)
                message = self.consumer.poll(timeout=1.0)

                if message is None:
                    continue

                if message.error():
                    if message.error().code() == KafkaError._PARTITION_EOF:
                        logger.debug(
                            f"[{self.consumer_id}] 파티션 끝 도달 - "
                            f"토픽: {message.topic()}, "
                            f"파티션: {message.partition()}"
                        )
                    else:
                        logger.error(
                            f"[{self.consumer_id}] 카프카 에러: {message.error()}"
                        )
                    continue

                self.process_message(message)

        except KeyboardInterrupt:
            logger.info(f"[{self.consumer_id}] 종료 신호 수신")

        except Exception as e:
            logger.error(f"[{self.consumer_id}] 예상치 못한 오류: {e}")
            import traceback
            traceback.print_exc()

        finally:
            self.close()

    def stop(self):
        """컨슈머 정지"""
        logger.info(f"[{self.consumer_id}] 컨슈머 정지 중...")
        self.running = False

    def close(self):
        """컨슈머 종료 및 리소스 정리"""
        logger.info(f"[{self.consumer_id}] 컨슈머 종료 중...")
        if self._dlq_producer:
            self._dlq_producer.flush(timeout=5)
        self.consumer.close()
        logger.info(f"[{self.consumer_id}] 컨슈머 종료 완료")
