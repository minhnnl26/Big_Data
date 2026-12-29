import sys
import os 

from pyspark.sql import SparkSession
from itertools import islice
from pyspark.sql import functions as F
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS

# 1. Nạp các module tự viết từ thư mục cha
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import KAFKA_BROKER, KAFKA_TOPIC_PRICES, INFLUX_URL, INFLUX_TOKEN, INFLUX_ORG, INFLUX_BUCKET
from utils.schemas import BINANCE_SCHEMA
from utils.market import realtime_candles, valid_trades
# [CHANGED] SCHEMA được định nghĩa trong utils/schemas.py để tái sử dụng cho nhiều job khác nhau

# 1. Khởi tạo Spark Session
builder = (
    SparkSession.builder.appName("Crypto_SpeedLayer_InfluxDB")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", os.getenv("SPARK_STREAM_PARTITIONS", "4"))
)
if os.getenv("SPARK_USE_PACKAGES", "0").lower() in {"1", "true", "yes"}:
    builder = builder.config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
    )
spark = builder.getOrCreate()

spark.sparkContext.setLogLevel("WARN")
print("🚀 [SPARK] Đã khởi động! Bắt đầu hút dữ liệu và bơm vào InfluxDB...")

# 2. Đọc dữ liệu từ Kafka
raw_stream = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", KAFKA_TOPIC_PRICES) \
    .option("startingOffsets", "latest") \
    .option("maxOffsetsPerTrigger", 100000) \
    .load()

# 3. Parse JSON
def parse_trades(stream):
    return valid_trades(
        stream.selectExpr("CAST(value AS STRING) AS json_string")
        .select(F.from_json("json_string", BINANCE_SCHEMA).alias("data"))
        .select("data.*")
    )


parsed_stream = parse_trades(raw_stream)
CHECKPOINT = os.getenv("SPEED_CHECKPOINT_DIR", "/tmp/cryptowatch-speed")
WATERMARK = os.getenv("TRADE_WATERMARK", "2 minutes")

# ==========================================
# 4. HÀM GHI DỮ LIỆU VÀO INFLUXDB THEO LÔ
# ==========================================
def write_points(batch_df, batch_id, measurement, fields):
    def point_for(row):
        point = Point(measurement).tag("symbol", row.symbol)
        if measurement == "market_data":
            # Preserve distinct trades matched in the same millisecond.
            ns = row.trade_time_ms * 1_000_000 + (row.trade_id or 0) % 1_000_000
            point.time(ns, write_precision="ns")
        else:
            point.time(row.point_time_ms, write_precision="ms")
        for field in fields:
            point.field(field, row[field])
        return point

    points = (point_for(row) for row in batch_df.toLocalIterator())
    count = 0
    with InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG) as client:
        with client.write_api(write_options=SYNCHRONOUS) as writer:
            while chunk := list(islice(points, 2000)):
                writer.write(bucket=INFLUX_BUCKET, record=chunk)
                count += len(chunk)
    if count:
        print(f"{measurement}: batch={batch_id} points={count}", flush=True)


def write_trades(batch_df, batch_id):
    write_points(batch_df, batch_id, "market_data", ("price", "volume"))


def write_candles(batch_df, batch_id):
    write_points(batch_df, batch_id, "ohlcv_1m", ohlcv_fields)


ohlcv_fields = ("open", "high", "low", "close", "volume", "trade_count", "avg_price")

candles = realtime_candles(
    parsed_stream.filter(F.col("trade_id") >= 0).withWatermark("event_time", WATERMARK)
)
raw_query = (
    parsed_stream.writeStream.foreachBatch(write_trades)
    .option("checkpointLocation", f"{CHECKPOINT}/trades")
    .trigger(processingTime="5 seconds")
    .start()
)
candle_query = (
    candles.writeStream.outputMode("update").foreachBatch(write_candles)
    .option("checkpointLocation", f"{CHECKPOINT}/candles")
    .trigger(processingTime="5 seconds")
    .start()
)
try:
    spark.streams.awaitAnyTermination()
finally:
    for query in (raw_query, candle_query):
        query.stop()
