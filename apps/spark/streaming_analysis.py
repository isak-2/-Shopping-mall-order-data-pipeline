"""
Spark Structured Streaming - 실시간 주문 분석

Kafka orders 토픽을 읽어 4개의 실시간 분석 테이블을 PostgreSQL에 저장합니다.

생성 테이블:
  - realtime_category_stats  : 카테고리별 매출 통계 (1분 윈도우)
  - realtime_payment_stats   : 결제수단별 점유율 (1분 윈도우)
  - realtime_age_payment_stats : 연령대 x 결제수단 분석 (1분 윈도우)
  - realtime_user_stats      : 유저별 누적 통계

모든 테이블은 outputMode("complete") + TRUNCATE 방식으로 갱신되어
중복 데이터 없이 항상 최신 상태를 유지합니다.
"""

import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, count, sum, avg, current_timestamp, expr
)
from pyspark.sql.types import StructType, StringType, IntegerType, TimestampType


# ==========================================
# 1. Spark Session 생성
# ==========================================
spark = SparkSession.builder \
    .appName("EcommerceRealtimeAnalytics") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
            "org.postgresql:postgresql:42.6.0") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# ==========================================
# 2. 연결 설정 (환경변수 기반)
# ==========================================
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "sesac_db")
POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "password")

JDBC_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"

KAFKA_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka1:29092,kafka2:29093,kafka3:29094"
)

# ==========================================
# 3. 스키마 정의 (Kafka 메시지 구조)
# ==========================================
order_details_schema = StructType() \
    .add("order_id", StringType()) \
    .add("user_id", StringType()) \
    .add("product_id", StringType()) \
    .add("category", StringType()) \
    .add("quantity", IntegerType()) \
    .add("total_amount", IntegerType()) \
    .add("payment_method", StringType()) \
    .add("user_region", StringType()) \
    .add("user_age_group", StringType()) \
    .add("created_at", TimestampType())

final_schema = StructType() \
    .add("event_type", StringType()) \
    .add("timestamp", StringType()) \
    .add("order", order_details_schema)

# ==========================================
# 4. Kafka 데이터 읽기
# ==========================================
df_raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_SERVERS) \
    .option("subscribe", "orders") \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()

# 데이터 파싱 (watermark 제거 → outputMode("complete") 사용 가능)
df_parsed = df_raw.selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json(col("json_str"), final_schema).alias("data")) \
    .select("data.order.*")

# ==========================================
# 5. 저장 도우미 함수
#    - TRUNCATE + INSERT 방식 (테이블 DROP 방지)
#    - 윈도우 테이블은 최근 2시간만 보관
# ==========================================
RETENTION_HOURS = 2


def create_writer(table_name, window_col=None):
    """
    outputMode("complete") + TRUNCATE 방식 writer

    Args:
        table_name: PostgreSQL 테이블명
        window_col: 윈도우 시작 컬럼명 (있으면 최근 데이터만 필터)
    """
    def write_to_postgres(df, epoch_id):
        if df.count() == 0:
            return

        # 윈도우 테이블은 최근 데이터만 보관 (메모리 + 저장 최적화)
        if window_col:
            df = df.filter(
                col(window_col) >= current_timestamp() - expr(f"INTERVAL {RETENTION_HOURS} HOURS")
            )

        df.write \
            .format("jdbc") \
            .option("url", JDBC_URL) \
            .option("driver", "org.postgresql.Driver") \
            .option("dbtable", table_name) \
            .option("user", POSTGRES_USER) \
            .option("password", POSTGRES_PASSWORD) \
            .option("truncate", "true") \
            .mode("overwrite") \
            .save()

        print(f"✅ [{table_name}] Batch {epoch_id} 저장 완료 ({df.count()}건)")
        sys.stdout.flush()

    return write_to_postgres


# ==========================================
# 6. [분석 1] 카테고리별 매출 (1분 윈도우)
# ==========================================
df_category = df_parsed \
    .groupBy(window("created_at", "1 minute"), "category") \
    .agg(
        count("order_id").alias("total_orders"),
        sum("total_amount").alias("total_revenue")
    ) \
    .select(
        col("window.start").alias("window_start"),
        "category", "total_orders", "total_revenue"
    )

query_category = df_category.writeStream \
    .queryName("CategoryAnalysis") \
    .outputMode("complete") \
    .foreachBatch(create_writer("realtime_category_stats", "window_start")) \
    .trigger(processingTime="10 seconds") \
    .start()

# ==========================================
# 7. [분석 2] 결제수단별 점유율 (1분 윈도우)
# ==========================================
df_payment = df_parsed \
    .groupBy(window("created_at", "1 minute"), "payment_method") \
    .agg(
        count("order_id").alias("count"),
        sum("total_amount").alias("revenue")
    ) \
    .select(
        col("window.start").alias("window_start"),
        "payment_method", "count", "revenue"
    )

query_payment = df_payment.writeStream \
    .queryName("PaymentAnalysis") \
    .outputMode("complete") \
    .foreachBatch(create_writer("realtime_payment_stats", "window_start")) \
    .trigger(processingTime="10 seconds") \
    .start()

# ==========================================
# 8. [분석 3] 연령대 x 결제수단 분석 (1분 윈도우)
# ==========================================
df_age_payment = df_parsed \
    .groupBy(window("created_at", "1 minute"), "user_age_group", "payment_method") \
    .agg(count("order_id").alias("count")) \
    .select(
        col("window.start").alias("window_start"),
        "user_age_group", "payment_method", "count"
    )

query_age_payment = df_age_payment.writeStream \
    .queryName("AgePaymentAnalysis") \
    .outputMode("complete") \
    .foreachBatch(create_writer("realtime_age_payment_stats", "window_start")) \
    .trigger(processingTime="10 seconds") \
    .start()

# ==========================================
# 9. [분석 4] 유저별 누적 통계
# ==========================================
df_user_stats = df_parsed \
    .groupBy("user_id") \
    .agg(
        count("order_id").alias("total_count"),
        sum("total_amount").alias("total_spent"),
        avg("total_amount").alias("avg_ticket")
    ) \
    .select("user_id", "total_count", "total_spent", "avg_ticket")

query_user_stats = df_user_stats.writeStream \
    .queryName("UserStatsAnalysis") \
    .outputMode("complete") \
    .foreachBatch(create_writer("realtime_user_stats")) \
    .trigger(processingTime="10 seconds") \
    .start()

# ==========================================
# 10. 실행 대기
# ==========================================
print(f"🚀 4개의 실시간 분석이 시작되었습니다!")
print(f"   - Kafka: {KAFKA_SERVERS}")
print(f"   - PostgreSQL: {POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}")
print(f"   - 윈도우 보관: 최근 {RETENTION_HOURS}시간")
print(f"   - 갱신 주기: 10초")

spark.streams.awaitAnyTermination()
