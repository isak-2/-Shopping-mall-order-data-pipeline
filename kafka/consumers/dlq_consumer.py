"""DLQ (Dead Letter Queue) Consumer - 실패 메시지 재처리

3개 DLQ 토픽(users.dlq, products.dlq, orders.dlq)을 구독하여
실패 메시지를 원본 핸들러 로직으로 재처리합니다.

무한루프 방지를 위해 KafkaConsumerBase 대신 confluent_kafka.Consumer를 직접 사용합니다.
"""

import sys
import os

current_dir = os.path.dirname(os.path.abspath(__file__))
project_root = os.path.dirname(os.path.dirname(current_dir))
if project_root not in sys.path:
    sys.path.append(project_root)

import json
import time
import logging
from confluent_kafka import Consumer, KafkaError
from sqlalchemy import func
from kafka.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_USERS_DLQ, KAFKA_TOPIC_PRODUCTS_DLQ, KAFKA_TOPIC_ORDERS_DLQ,
)
from database import crud, database, models

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# 영구 실패 메시지 전용 로거
failure_logger = logging.getLogger('dlq_permanent_failures')
failure_logger.setLevel(logging.ERROR)
_failure_handler = logging.FileHandler('/var/log/dlq_permanent_failures.log')
_failure_handler.setFormatter(logging.Formatter('%(asctime)s - %(message)s'))
failure_logger.addHandler(_failure_handler)

DLQ_TOPICS = [KAFKA_TOPIC_USERS_DLQ, KAFKA_TOPIC_PRODUCTS_DLQ, KAFKA_TOPIC_ORDERS_DLQ]

# 일시적 에러 (재시도 가능)
TRANSIENT_ERROR_TYPES = {'OperationalError', 'TimeoutError', 'ConnectionError', 'DatabaseError'}


class DLQConsumer:
    """DLQ 컨슈머 - 실패 메시지 재처리

    confluent_kafka.Consumer를 직접 사용하여 DLQ-of-DLQ 무한루프를 방지합니다.
    original_topic 기반으로 적절한 핸들러에 라우팅합니다.
    """

    def __init__(self, consumer_id: str = "dlq_consumer_1"):
        self.consumer_id = consumer_id
        self.running = True
        self.db = database.SessionLocal()

        # 통계
        self.stats = {'reprocessed': 0, 'permanent_failures': 0, 'transient_retries': 0}

        # Raw Kafka Consumer (KafkaConsumerBase 사용 X → DLQ 무한루프 방지)
        self.consumer = Consumer({
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'group.id': 'dlq_group',
            'client.id': consumer_id,
            'enable.auto.commit': False,
            'auto.offset.reset': 'earliest',
            'session.timeout.ms': 30000,
            'heartbeat.interval.ms': 10000,
        })
        self.consumer.subscribe(DLQ_TOPICS)

        # 핸들러 라우팅 테이블 (original_topic → handler)
        self.handlers = {
            'users': self._handle_user,
            'products': self._handle_product,
            'orders': self._handle_order,
        }

        logger.info(f"[{self.consumer_id}] DLQ 컨슈머 초기화 완료")
        logger.info(f"[{self.consumer_id}] 구독 토픽: {DLQ_TOPICS}")

    def process_dlq_message(self, message):
        """DLQ 메시지 파싱 → 원본 핸들러로 라우팅"""
        try:
            # 1. DLQ envelope 파싱
            dlq_envelope = json.loads(message.value().decode('utf-8'))
            original_topic = dlq_envelope.get('original_topic')
            original_value = dlq_envelope.get('original_value')
            original_error_type = dlq_envelope.get('error_type', 'Unknown')

            if not original_topic or not original_value:
                logger.error(f"[{self.consumer_id}] 잘못된 DLQ 메시지 형식")
                self._log_permanent_failure(dlq_envelope, "잘못된 DLQ 메시지 형식")
                self.consumer.commit(message=message)
                return

            # 2. 원본 메시지 파싱
            original_data = json.loads(original_value)

            # 3. 핸들러 라우팅
            handler = self.handlers.get(original_topic)
            if not handler:
                logger.error(f"[{self.consumer_id}] 알 수 없는 토픽: {original_topic}")
                self._log_permanent_failure(dlq_envelope, f"알 수 없는 토픽: {original_topic}")
                self.consumer.commit(message=message)
                return

            # 4. 재처리 실행
            handler(original_data)

            # 5. 성공 → 커밋
            self.consumer.commit(message=message)
            self.stats['reprocessed'] += 1
            logger.info(
                f"[{self.consumer_id}] DLQ 재처리 성공 - "
                f"토픽: {original_topic}, "
                f"원본오프셋: {dlq_envelope.get('original_offset')}, "
                f"원본에러: {original_error_type}"
            )

        except json.JSONDecodeError as e:
            logger.error(f"[{self.consumer_id}] DLQ 메시지 JSON 파싱 실패: {e}")
            self.consumer.commit(message=message)
            self.stats['permanent_failures'] += 1

        except Exception as e:
            error_type = type(e).__name__
            if error_type in TRANSIENT_ERROR_TYPES:
                # 일시적 에러 → 커밋 안함 (재전달)
                logger.warning(
                    f"[{self.consumer_id}] 일시적 에러 (재시도 예정) - {error_type}: {e}"
                )
                self.stats['transient_retries'] += 1
                time.sleep(5)
            else:
                # 영구적 에러 → 로그 기록 후 스킵
                logger.error(
                    f"[{self.consumer_id}] 영구 실패 - {error_type}: {e}"
                )
                self._log_permanent_failure(dlq_envelope, f"{error_type}: {e}")
                self.consumer.commit(message=message)
                self.stats['permanent_failures'] += 1

    # ========================================
    # 핸들러 (기존 Consumer 로직 동일)
    # ========================================

    def _handle_user(self, data: dict):
        """유저 메시지 재처리 (UserConsumer 로직 동일)"""
        user_data = data.get('user', data)

        existing = crud.get_user(self.db, user_data['user_id'])
        if existing:
            logger.debug(f"[{self.consumer_id}] 이미 존재하는 유저: {user_data['user_id']}")
            return

        import database.crud as crud_module
        original_kafka_enabled = crud_module.KAFKA_ENABLED
        crud_module.KAFKA_ENABLED = False
        try:
            crud.create_user(self.db, user_data)
        finally:
            crud_module.KAFKA_ENABLED = original_kafka_enabled

    def _handle_product(self, data: dict):
        """상품 메시지 재처리 (ProductConsumer 로직 동일)"""
        product_data = data.get('product', data)

        existing = crud.get_product(self.db, product_data['product_id'])
        if existing:
            logger.debug(f"[{self.consumer_id}] 이미 존재하는 상품: {product_data['product_id']}")
            return

        db_product = models.Product(**product_data)
        self.db.add(db_product)
        self.db.commit()

    def _handle_order(self, data: dict):
        """주문 메시지 재처리 (OrderConsumer 로직 동일)"""
        order_data = data.get('order', data)

        existing = crud.get_order(self.db, order_data['order_id'])
        if existing:
            logger.debug(f"[{self.consumer_id}] 이미 존재하는 주문: {order_data['order_id']}")
            return

        db_order = models.Order(**order_data)
        self.db.add(db_order)

        user_id = order_data.get('user_id')
        if user_id:
            self.db.query(models.User).filter(
                models.User.user_id == user_id
            ).update({
                models.User.last_ordered_at: db_order.created_at
            })

        product_id = order_data.get('product_id')
        if product_id:
            self.db.query(models.Product).filter(
                models.Product.product_id == product_id
            ).update({
                models.Product.order_count: func.coalesce(models.Product.order_count, 0) + 1
            })

        self.db.commit()

    # ========================================
    # 영구 실패 로깅
    # ========================================

    def _log_permanent_failure(self, dlq_envelope: dict, new_error: str):
        """영구 실패 메시지를 파일에 기록"""
        record = {
            'timestamp': time.strftime('%Y-%m-%dT%H:%M:%S'),
            'original_topic': dlq_envelope.get('original_topic'),
            'original_key': dlq_envelope.get('original_key'),
            'original_offset': dlq_envelope.get('original_offset'),
            'original_error': dlq_envelope.get('error'),
            'original_error_type': dlq_envelope.get('error_type'),
            'dlq_reprocess_error': new_error,
        }
        failure_logger.error(json.dumps(record, ensure_ascii=False))

    # ========================================
    # 메인 루프
    # ========================================

    def _print_stats(self):
        """통계 출력"""
        total = sum(self.stats.values())
        if total > 0:
            logger.info(
                f"[DLQ 통계] 재처리: {self.stats['reprocessed']}건 | "
                f"영구실패: {self.stats['permanent_failures']}건 | "
                f"일시재시도: {self.stats['transient_retries']}건"
            )

    def start(self):
        """DLQ 컨슈머 시작"""
        logger.info(f"[{self.consumer_id}] DLQ 컨슈머 시작...")
        msg_count = 0

        try:
            while self.running:
                message = self.consumer.poll(timeout=1.0)

                if message is None:
                    continue

                if message.error():
                    if message.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    logger.error(f"[{self.consumer_id}] 카프카 에러: {message.error()}")
                    continue

                self.process_dlq_message(message)
                msg_count += 1

                if msg_count % 100 == 0:
                    self._print_stats()

        except KeyboardInterrupt:
            logger.info(f"[{self.consumer_id}] 종료 신호 수신")

        except Exception as e:
            logger.error(f"[{self.consumer_id}] 예상치 못한 오류: {e}")
            import traceback
            traceback.print_exc()

        finally:
            self._print_stats()
            self.consumer.close()
            self.db.close()
            logger.info(f"[{self.consumer_id}] DLQ 컨슈머 종료 완료")

    def stop(self):
        self.running = False


def main():
    import argparse

    parser = argparse.ArgumentParser(description='DLQ 컨슈머 (실패 메시지 재처리)')
    parser.add_argument('--id', type=str, default='dlq_consumer_1', help='컨슈머 ID')
    args = parser.parse_args()

    consumer = DLQConsumer(consumer_id=args.id)
    consumer.start()


if __name__ == "__main__":
    main()
