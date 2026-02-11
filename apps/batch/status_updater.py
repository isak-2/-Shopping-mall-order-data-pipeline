"""
고객 상태 갱신 배치 작업 (등급 + 휴면)

10분마다 전체 고객의 등급과 활동 상태를 갱신합니다.

[등급 갱신]
- 6개월 누적 기준으로 등급 결정:
  - BRONZE: 기본 (조건 미달)
  - SILVER: 50만원 이상 + 5회 이상
  - GOLD: 200만원 이상 + 15회 이상
  - VIP: 500만원 이상 + 30회 이상
- 강등은 한 번에 1단계씩만 허용 (VIP→GOLD→SILVER→BRONZE)

[휴면 전환]
- ACTIVE → DORMANT: 6개월간 캐시 적재(로그인) 없음 AND 주문 없음
- DORMANT → ACTIVE: 캐시 적재(로그인) 또는 주문이 발생하면 복귀
"""

import os
import sys
import time
import logging
from datetime import datetime, timedelta

# 프로젝트 루트를 sys.path에 추가
current_dir = os.path.dirname(os.path.abspath(__file__))
project_root = os.path.dirname(os.path.dirname(current_dir))
if project_root not in sys.path:
    sys.path.insert(0, project_root)

from sqlalchemy import func, text
from sqlalchemy.orm import Session

from database.database import SessionLocal
from database.models import User, Order
from cache.client import get_redis_client
from cache.config import REDIS_ENABLED

# 로깅 설정
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


# ============================================================
# 등급 기준 (6개월 누적)
# ============================================================

GRADE_CRITERIA = {
    "VIP":     {"min_amount": 5_000_000, "min_orders": 30},
    "GOLD":    {"min_amount": 2_000_000, "min_orders": 15},
    "SILVER":  {"min_amount":   500_000, "min_orders": 5},
    "BRONZE":  {"min_amount":         0, "min_orders": 0},
}

GRADE_ORDER = ["BRONZE", "SILVER", "GOLD", "VIP"]

# 갱신 주기
REFRESH_INTERVAL = 600  # 10분 (초)

# 휴면 판단 기간
DORMANT_DAYS = 180  # 6개월


def determine_grade(total_amount: int, order_count: int) -> str:
    """누적 금액과 주문 횟수로 등급 결정"""
    for grade, criteria in GRADE_CRITERIA.items():
        if total_amount >= criteria["min_amount"] and order_count >= criteria["min_orders"]:
            return grade
    return "BRONZE"


def update_all_grades(db: Session, reference_date: datetime = None) -> dict:
    """
    전체 고객 등급 갱신

    Args:
        db: SQLAlchemy 세션
        reference_date: 기준 날짜 (None이면 현재 시각)

    Returns:
        갱신 통계 딕셔너리
    """
    if reference_date is None:
        reference_date = datetime.now()

    # 6개월 전 날짜
    six_months_ago = reference_date - timedelta(days=180)

    stats = {
        "total_users": 0,
        "upgraded": 0,
        "downgraded": 0,
        "unchanged": 0,
        "grade_counts": {"VIP": 0, "GOLD": 0, "SILVER": 0, "BRONZE": 0},
    }

    # 1. 6개월간 주문 집계 (user_id별 총 금액, 주문 수)
    order_summary = (
        db.query(
            Order.user_id,
            func.sum(Order.total_amount).label("total_amount"),
            func.count(Order.order_id).label("order_count"),
        )
        .filter(Order.created_at >= six_months_ago)
        .filter(Order.status == "Success")
        .group_by(Order.user_id)
        .all()
    )

    # user_id → (total_amount, order_count) 매핑
    user_orders = {}
    for row in order_summary:
        user_orders[row.user_id] = (row.total_amount or 0, row.order_count or 0)

    # 2. 전체 유저 조회 및 등급 갱신
    users = db.query(User).all()
    stats["total_users"] = len(users)

    for user in users:
        total_amount, order_count = user_orders.get(user.user_id, (0, 0))
        new_grade = determine_grade(total_amount, order_count)
        old_grade = user.grade

        if new_grade != old_grade:
            old_idx = GRADE_ORDER.index(old_grade) if old_grade in GRADE_ORDER else 0
            new_idx = GRADE_ORDER.index(new_grade)

            if new_idx > old_idx:
                # 승급: 제한 없이 즉시 반영
                stats["upgraded"] += 1
            else:
                # 강등: 한 번에 1단계만
                new_idx = old_idx - 1
                new_grade = GRADE_ORDER[new_idx]
                stats["downgraded"] += 1

            user.grade = new_grade
        else:
            stats["unchanged"] += 1

        stats["grade_counts"][new_grade] += 1

    # 3. 커밋
    db.commit()

    return stats


# ============================================================
# 휴면 상태 전환
# ============================================================

def update_all_statuses(db: Session, reference_date: datetime = None) -> dict:
    """
    전체 고객 활동 상태 갱신

    - ACTIVE → DORMANT: 6개월간 로그인(캐시 적재) 없음 AND 주문 없음
    - DORMANT → ACTIVE: 로그인 또는 주문이 6개월 이내에 있으면 복귀

    Args:
        db: SQLAlchemy 세션
        reference_date: 기준 날짜 (None이면 현재 시각)

    Returns:
        상태 갱신 통계 딕셔너리
    """
    if reference_date is None:
        reference_date = datetime.now()

    six_months_ago = reference_date - timedelta(days=DORMANT_DAYS)

    stats = {
        "to_dormant": 0,
        "to_active": 0,
        "status_counts": {"ACTIVE": 0, "DORMANT": 0},
    }

    # 1. ACTIVE → DORMANT: 6개월간 로그인도 주문도 없는 유저
    to_dormant = (
        db.query(User)
        .filter(User.status == "ACTIVE")
        .filter(
            (User.last_login_at.is_(None)) | (User.last_login_at < six_months_ago)
        )
        .filter(
            (User.last_ordered_at.is_(None)) | (User.last_ordered_at < six_months_ago)
        )
        .update(
            {User.status: "DORMANT"},
            synchronize_session="fetch",
        )
    )
    stats["to_dormant"] = to_dormant

    # 2. DORMANT → ACTIVE: 6개월 이내 로그인 또는 주문이 있는 유저
    to_active = (
        db.query(User)
        .filter(User.status == "DORMANT")
        .filter(
            (User.last_login_at >= six_months_ago) | (User.last_ordered_at >= six_months_ago)
        )
        .update(
            {User.status: "ACTIVE"},
            synchronize_session="fetch",
        )
    )
    stats["to_active"] = to_active

    db.commit()

    # 3. 현재 상태 집계
    for status, count in db.query(User.status, func.count()).group_by(User.status).all():
        stats["status_counts"][status] = count

    return stats


def update_login_from_redis(db: Session) -> int:
    """
    Redis Set에서 캐시 적재(로그인) 추적 데이터를 가져와 DB에 반영

    cache_worker가 50초마다 SADD로 기록한 user_id들을
    한 번에 꺼내서 last_login_at을 현재 시각으로 업데이트 후 Set 초기화

    Returns:
        업데이트된 유저 수
    """
    if not REDIS_ENABLED:
        return 0

    try:
        redis_client = get_redis_client()
        if not redis_client.is_connected():
            logger.warning("Redis 연결 안됨 - 로그인 추적 건너뜀")
            return 0

        # Redis Set에서 모든 user_id 꺼내기
        tracked_key = 'login:tracked_users'
        user_ids = redis_client.client.smembers(tracked_key)

        if not user_ids:
            logger.info("로그인 추적 데이터 없음")
            return 0

        # bulk UPDATE: last_login_at = 현재 시각 + DORMANT → ACTIVE 전환
        now = datetime.now()
        updated = (
            db.query(User)
            .filter(User.user_id.in_(user_ids))
            .update(
                {User.last_login_at: now, User.status: "ACTIVE"},
                synchronize_session=False,
            )
        )
        db.commit()

        # Set 초기화
        redis_client.client.delete(tracked_key)

        logger.info(f"로그인 반영 완료: {updated}명 (추적 {len(user_ids)}명)")
        return updated

    except Exception as e:
        logger.error(f"로그인 추적 반영 실패: {e}")
        return 0


def backfill_last_ordered_at(db: Session) -> int:
    """
    기존 주문 데이터를 기반으로 last_ordered_at이 NULL인 유저 백필

    시스템 시작 시 1회 실행하여 기존 데이터와 새 스키마를 동기화합니다.

    Returns:
        업데이트된 유저 수
    """
    result = db.execute(text("""
        UPDATE users
        SET last_ordered_at = sub.max_ordered,
            status = 'ACTIVE'
        FROM (
            SELECT user_id, MAX(created_at) AS max_ordered
            FROM orders
            WHERE status = 'Success'
            GROUP BY user_id
        ) sub
        WHERE users.user_id = sub.user_id
          AND users.last_ordered_at IS NULL
    """))
    db.commit()
    updated = result.rowcount
    return updated


class StatusUpdaterWorker:
    """10분마다 등급과 활동 상태를 갱신하는 워커"""

    def __init__(self, interval: int = REFRESH_INTERVAL):
        self.interval = interval
        self.running = True
        self.refresh_count = 0

    def run_once(self):
        """1회 로그인 반영 + 등급 + 상태 갱신 실행"""
        db = SessionLocal()
        try:
            # 0. Redis에서 로그인 추적 데이터 반영
            login_count = update_login_from_redis(db)

            # 1. 등급 갱신
            grade_stats = update_all_grades(db)
            self.refresh_count += 1

            logger.info(
                f"등급 갱신 #{self.refresh_count} 완료 - "
                f"총 {grade_stats['total_users']}명 | "
                f"승급 {grade_stats['upgraded']}명 | 강등 {grade_stats['downgraded']}명 | "
                f"유지 {grade_stats['unchanged']}명"
            )
            logger.info(
                f"  등급 분포: VIP {grade_stats['grade_counts']['VIP']}명 | "
                f"GOLD {grade_stats['grade_counts']['GOLD']}명 | "
                f"SILVER {grade_stats['grade_counts']['SILVER']}명 | "
                f"BRONZE {grade_stats['grade_counts']['BRONZE']}명"
            )

            # 2. 휴면 상태 갱신
            status_stats = update_all_statuses(db)

            logger.info(
                f"상태 갱신 완료 - "
                f"휴면 전환 {status_stats['to_dormant']}명 | "
                f"활성 복귀 {status_stats['to_active']}명"
            )
            logger.info(
                f"  상태 분포: ACTIVE {status_stats['status_counts'].get('ACTIVE', 0)}명 | "
                f"DORMANT {status_stats['status_counts'].get('DORMANT', 0)}명"
            )

        except Exception as e:
            logger.error(f"갱신 실패: {e}")
            import traceback
            traceback.print_exc()
        finally:
            db.close()

    def start(self):
        """워커 시작 (무한 루프)"""
        print("""
╔════════════════════════════════════════════════════════════╗
║      고객 상태 갱신 배치 워커 (등급 + 휴면, 10분 주기)       ║
╚════════════════════════════════════════════════════════════╝
        """)
        print(f"설정:")
        print(f"  - 갱신 주기: {self.interval}초 ({self.interval // 60}분)")
        print(f"  - 등급 기준 (6개월 누적):")
        print(f"    VIP:    500만원 이상 + 30회 이상")
        print(f"    GOLD:   200만원 이상 + 15회 이상")
        print(f"    SILVER: 50만원 이상 + 5회 이상")
        print(f"    BRONZE: 기본 (조건 미달)")
        print(f"  - 강등: 한 번에 1단계씩만 (VIP->GOLD->SILVER->BRONZE)")
        print(f"  - 휴면: {DORMANT_DAYS}일간 로그인+주문 없으면 DORMANT")
        print(f"  - Ctrl+C로 중지\n")

        # 기존 데이터 백필 (last_ordered_at이 NULL인 유저 → 주문이력 기반으로 채움)
        logger.info("기존 데이터 백필 시작...")
        db = SessionLocal()
        try:
            backfilled = backfill_last_ordered_at(db)
            if backfilled > 0:
                logger.info(f"백필 완료: {backfilled}명의 last_ordered_at 갱신 + ACTIVE 전환")
            else:
                logger.info("백필 대상 없음 (이미 동기화됨)")
        finally:
            db.close()

        # 최초 1회 즉시 실행
        logger.info("최초 갱신 시작...")
        self.run_once()

        try:
            while self.running:
                time.sleep(self.interval)

                if not self.running:
                    break

                self.run_once()

        except KeyboardInterrupt:
            logger.info("종료 신호 수신...")
            self.running = False

        print(f"\n{'='*60}")
        print(f"최종 통계: 총 {self.refresh_count}회 갱신 완료")
        print(f"{'='*60}\n")


def main():
    """메인 실행 함수"""
    import argparse

    parser = argparse.ArgumentParser(description='고객 상태 갱신 배치 작업 (등급 + 휴면)')
    parser.add_argument(
        '--interval',
        type=int,
        default=REFRESH_INTERVAL,
        help=f'갱신 주기 (초) (기본값: {REFRESH_INTERVAL})'
    )
    parser.add_argument(
        '--once',
        action='store_true',
        help='1회만 실행 후 종료'
    )
    args = parser.parse_args()

    worker = StatusUpdaterWorker(interval=args.interval)

    if args.once:
        # --once 모드에서도 백필 먼저 실행
        db = SessionLocal()
        try:
            backfilled = backfill_last_ordered_at(db)
            if backfilled > 0:
                logger.info(f"백필 완료: {backfilled}명의 last_ordered_at 갱신 + ACTIVE 전환")
        finally:
            db.close()
        worker.run_once()
    else:
        worker.start()


if __name__ == "__main__":
    main()
