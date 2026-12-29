"""
BATCH LAYER — Lambda Architecture
=================================
Chạy định kỳ (cronjob / spark-submit), xử lý dữ liệu lịch sử từ Kafka
từ đầu topic → tính toán OHLCV, thống kê thị trường → ghi vào PostgreSQL + MinIO.
"""

import sys
import os
import argparse
from datetime import datetime, timedelta, timezone
from uuid import uuid4
import psycopg2 # Yêu cầu cài đặt thêm: pip install psycopg2-binary
from psycopg2 import sql

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ── đường dẫn module ──────────────────────────────────────────────────────────
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import (
    KAFKA_BROKER, KAFKA_TOPIC_PRICES,
    PG_URL, PG_USER, PG_PASSWORD, PG_DRIVER, PG_HOST, PG_PORT, PG_DB,
    # KHUYÊN DÙNG: Thêm 2 biến này vào settings.py của bạn
    # KAFKA_SASL_USER, KAFKA_SASL_PASSWORD 
)
from utils.schemas import BINANCE_SCHEMA
from utils.market import ohlcv_aggregates, trade_order, valid_trades

# # --- TẠM THỜI HARDCODE (Nếu bạn chưa thêm vào settings.py) ---
# KAFKA_SASL_USER = "admin"       # Thay bằng user Kafka của bạn
# KAFKA_SASL_PASSWORD = "admin123" # Thay bằng pass Kafka của bạn

# ── parse argument ────────────────────────────────────────────────────────────
parser = argparse.ArgumentParser()
parser.add_argument("--mode", default="micro", choices=["batch", "micro"])
parser.add_argument("--offset-minutes", type=int, default=120,
                    help="Đọc dữ liệu trong N phút gần nhất (chế độ micro)")
args = parser.parse_args()

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
# ════════════════════════════════════════════════════════════════════════════
# 1. KHỞI TẠO SPARK SESSION (Đã cập nhật Mật khẩu MinIO)
# ════════════════════════════════════════════════════════════════════════════
builder = (
    SparkSession.builder
    .appName("Crypto_BatchLayer")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", os.getenv("SPARK_BATCH_PARTITIONS", "8"))
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.access.key", os.getenv("MINIO_ROOT_USER", "minioadmin"))
    .config("spark.hadoop.fs.s3a.secret.key", os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123"))
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
)
if os.getenv("SPARK_USE_PACKAGES", "0").lower() in {"1", "true", "yes"}:
    builder = builder.config(
        "spark.jars.packages",
        "org.postgresql:postgresql:42.6.0,"
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
        "org.apache.hadoop:hadoop-aws:3.3.4,"
        "com.amazonaws:aws-java-sdk-bundle:1.12.262",
    )
spark = builder.getOrCreate()

spark.sparkContext.setLogLevel("WARN")
print(f"🗄️  [BATCH LAYER] Khởi động — mode: {args.mode}")

# ════════════════════════════════════════════════════════════════════════════
# 2. ĐỌC DỮ LIỆU TỪ KAFKA (Đã bổ sung Bảo mật SASL/SCRAM)
# ════════════════════════════════════════════════════════════════════════════
# kafka_options = {
#     "kafka.bootstrap.servers": KAFKA_BROKER,
#     "subscribe": KAFKA_TOPIC_PRICES,
#     "startingOffsets": "earliest" if args.mode == "batch" else "latest",
#     "failOnDataLoss": "false",
#     # -- CẤU HÌNH BẢO MẬT --
#     "kafka.security.protocol": "SASL_PLAINTEXT",
#     "kafka.sasl.mechanism": "SCRAM-SHA-256",
#     "kafka.sasl.jaas.config": f'org.apache.kafka.common.security.scram.ScramLoginModule required username="{KAFKA_SASL_USER}" password="{KAFKA_SASL_PASSWORD}";'
# }

kafka_options = {
    "kafka.bootstrap.servers": KAFKA_BROKER,
    "subscribe": KAFKA_TOPIC_PRICES,
    "startingOffsets": "earliest",
    "failOnDataLoss": "false"
    # Đã xóa các dòng security.protocol, sasl.mechanism và sasl.jaas.config
}

raw_df = spark.read.format("kafka").options(**kafka_options).load()

trades = valid_trades(
    raw_df.selectExpr("CAST(value AS STRING) as json_string", "timestamp as kafka_ts")
    .select(
        F.from_json(F.col("json_string"), BINANCE_SCHEMA).alias("data"),
        F.col("kafka_ts"),
    )
    .select("data.*", "kafka_ts")
)

now = datetime.now(timezone.utc)
cutoff = now - timedelta(minutes=args.offset_minutes)
if args.mode == "micro":
    # Read past the cutoff to find the beginning of any overlapping 4h bar
    # and one earlier trade as evidence of coverage for that symbol.
    trades = trades.filter(F.col("event_time") >= F.lit(cutoff - timedelta(hours=8)))
trades = trades.filter(F.col("event_time") < F.lit(now))
duplicate_order = Window.partitionBy("symbol", "trade_id").orderBy(
    "event_time", "kafka_ts", "price", "volume", "timestamp", "ingest_time"
)
unique_trades = (
    trades.filter(F.col("trade_id").isNotNull())
    .withColumn("duplicate_rank", F.row_number().over(duplicate_order))
    .filter(F.col("duplicate_rank") == 1)
    .drop("duplicate_rank")
    .unionByName(trades.filter(F.col("trade_id").isNull()))
    .cache()
)
coverage = unique_trades.groupBy("symbol").agg(F.min("event_time").alias("first_trade"))
parsed_df = unique_trades
if args.mode == "micro":
    parsed_df = parsed_df.filter(F.col("event_time") >= F.lit(cutoff))
    print(f"Micro-batch lookback: {args.offset_minutes} minutes")


def closed_windows(df, minutes):
    windows = df.withColumn("bar", F.window("event_time", f"{minutes} minutes"))
    windows = (
        windows.join(coverage, "symbol")
        # Coverage bounds avoid knowingly partial first/last windows. They
        # cannot prove that no trades were missed inside the observed range.
        .filter((F.col("bar.start") >= F.col("first_trade")) & (F.col("bar.end") <= F.lit(now)))
    )
    if args.mode == "micro":
        windows = windows.filter(F.col("bar.end") > F.lit(cutoff))
    return windows

# ════════════════════════════════════════════════════════════════════════════
# 3. TÍNH TOÁN OHLCV (1-GIỜ VÀ 4-GIỜ CANDLES)
# ════════════════════════════════════════════════════════════════════════════
def compute_ohlcv(df, interval_minutes, interval_label):
    candles = (
        closed_windows(df, interval_minutes)
        .groupBy("symbol", "bar")
        .agg(*ohlcv_aggregates())
        .withColumn("interval", F.lit(interval_label))
        .withColumn("open_time", F.col("bar.start"))
        .withColumn("close_time", F.col("bar.end"))
        .withColumn("high_low_pct", F.round((F.col("high") - F.col("low")) / F.col("low") * 100, 4))
        .withColumn("close_change_pct", F.round((F.col("close") - F.col("open")) / F.col("open") * 100, 4))
        .drop("bar")
        .orderBy("symbol", "open_time")
    )
    return candles

ohlcv_1m = compute_ohlcv(unique_trades, 1, "1m")
ohlcv_1h = compute_ohlcv(unique_trades, 60, "1h")
ohlcv_4h = compute_ohlcv(unique_trades, 240, "4h")

# ════════════════════════════════════════════════════════════════════════════
# 4. THỐNG KÊ THỊ TRƯỜNG & SYMBOL PROFILES
# ════════════════════════════════════════════════════════════════════════════
def compute_market_stats(df, window_minutes, label):
    stats = (
        closed_windows(df, window_minutes)
        .groupBy("symbol", "bar")
        .agg(
            F.sum(F.col("price") * F.col("volume")).alias("price_volume_sum"),
            F.sum("volume").alias("total_volume"),
            F.avg("price").alias("avg_price"),
            F.max("price").alias("max_price"),
            F.min("price").alias("min_price"),
            F.count("*").alias("trade_count"),
            F.stddev("price").alias("price_stddev"),
        )
        .withColumn("vwap", F.round(F.col("price_volume_sum") / F.col("total_volume"), 4))
        .withColumn("volatility", F.round(F.col("price_stddev") / F.col("avg_price") * 100, 4))
        .withColumn("window_start", F.col("bar.start"))
        .withColumn("window_end", F.col("bar.end"))
        .withColumn("window_label", F.lit(label))
        .drop("bar", "price_volume_sum", "price_stddev")
        .orderBy("symbol", "window_start")
    )
    return stats

stats_1h = compute_market_stats(unique_trades, 60, "1h")
stats_4h = compute_market_stats(unique_trades, 240, "4h")

symbol_profiles = (
    parsed_df
    .groupBy("symbol")
    .agg(
        F.max_by("price", trade_order()).alias("last_price"),
        F.sum("volume").alias("volume_total"),
        F.max("event_time").alias("latest_event_time"),
    )
    .withColumn("price_change_pct", F.lit(0.0))
    .withColumn("updated_at", F.current_timestamp())
    .drop("latest_event_time")
)

# ════════════════════════════════════════════════════════════════════════════
# 5. GHI VÀO POSTGRESQL (Sử dụng cơ chế Upsert chống lỗi)
# ════════════════════════════════════════════════════════════════════════════
pg_options = {
    "url": PG_URL,
    "user": PG_USER,
    "password": PG_PASSWORD,
    "driver": PG_DRIVER,
}

def upsert_to_pg(df, table_name, id_cols):
    if df.isEmpty():
        return
    staging_table = f"{table_name}_stage_{uuid4().hex[:12]}"
    columns = df.columns
    column_list = sql.SQL(", ").join(map(sql.Identifier, columns))
    updates = sql.SQL(", ").join(
        sql.SQL("{0} = EXCLUDED.{0}").format(sql.Identifier(column))
        for column in columns if column not in id_cols
    )
    conn = psycopg2.connect(host=PG_HOST, port=PG_PORT, dbname=PG_DB,
                            user=PG_USER, password=PG_PASSWORD)
    try:
        df.write.format("jdbc").options(**pg_options, dbtable=staging_table).save()
        with conn, conn.cursor() as cursor:
            cursor.execute(
                sql.SQL("INSERT INTO {} ({}) SELECT {} FROM {} ON CONFLICT ({}) DO UPDATE SET {}")
                .format(sql.Identifier(table_name), column_list, column_list,
                        sql.Identifier(staging_table), sql.SQL(", ").join(map(sql.Identifier, id_cols)), updates)
            )
    finally:
        try:
            with conn, conn.cursor() as cursor:
                cursor.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(sql.Identifier(staging_table)))
        finally:
            conn.close()


print("\n📤 Bắt đầu ghi vào PostgreSQL...")
upsert_to_pg(ohlcv_1m,  "ohlcv_candles",  ["symbol", "interval", "open_time"])
upsert_to_pg(ohlcv_1h,  "ohlcv_candles",  ["symbol", "interval", "open_time"])
upsert_to_pg(ohlcv_4h,  "ohlcv_candles",  ["symbol", "interval", "open_time"])
upsert_to_pg(stats_1h,  "market_stats",   ["symbol", "window_label", "window_start"])
upsert_to_pg(stats_4h,  "market_stats",   ["symbol", "window_label", "window_start"])
upsert_to_pg(symbol_profiles, "symbol_profiles", ["symbol"])

# ════════════════════════════════════════════════════════════════════════════
# 6. GHI VÀO MINIO (Data Lake)
# ════════════════════════════════════════════════════════════════════════════
MINIO_PATH = "s3a://processed-data"

def write_parquet(df, path_suffix):
    if df.isEmpty():
        return
    full_path = f"{MINIO_PATH}/{path_suffix}"
    df.write.format("parquet").mode("overwrite").option("path", full_path).save()
    print(f"   ✅ Đã ghi parquet vào {full_path}")

print("\n📦 Bắt đầu ghi vào MinIO (Data Lake)...")
write_parquet(parsed_df,        "raw/kafka_prices")
write_parquet(ohlcv_1m,         "processed/ohlcv_1m")
write_parquet(ohlcv_1h,         "processed/ohlcv_1h")
write_parquet(ohlcv_4h,         "processed/ohlcv_4h")
write_parquet(stats_1h,         "processed/market_stats_1h")
write_parquet(stats_4h,         "processed/market_stats_4h")
write_parquet(symbol_profiles,  "processed/symbol_profiles")

print("🗄️  [BATCH LAYER] Hoàn tất!")
spark.stop()
