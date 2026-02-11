from sqlalchemy import text
from .database import engine, Base
from . import models


# Spark Streaming이 사용하는 실시간 분석 테이블
# Spark가 실행되면 TRUNCATE + INSERT로 갱신하므로, 여기서는 빈 테이블만 생성
SPARK_TABLES_SQL = [
    """
    CREATE TABLE IF NOT EXISTS realtime_user_stats (
        user_id TEXT,
        total_count BIGINT,
        total_spent BIGINT,
        avg_ticket DOUBLE PRECISION
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS realtime_category_stats (
        window_start TIMESTAMP,
        category TEXT,
        total_orders BIGINT,
        total_revenue BIGINT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS realtime_payment_stats (
        window_start TIMESTAMP,
        payment_method TEXT,
        count BIGINT,
        revenue BIGINT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS realtime_age_payment_stats (
        window_start TIMESTAMP,
        user_age_group TEXT,
        payment_method TEXT,
        count BIGINT
    )
    """,
]


def init_db():
    print("Creating tables in the database...")
    Base.metadata.create_all(bind=engine)

    # Spark Streaming 실시간 분석 테이블 생성
    print("Creating Spark streaming tables...")
    with engine.connect() as conn:
        for sql in SPARK_TABLES_SQL:
            conn.execute(text(sql))
        conn.commit()
    print("Tables created successfully!")


if __name__ == "__main__":
    init_db()
