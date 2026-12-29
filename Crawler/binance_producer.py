import os
import json
import logging
import math
import signal
import threading
import time
import websocket
import boto3 # Thư viện để làm việc với MinIO/S3
from botocore.config import Config
from kafka import KafkaProducer
from dotenv import load_dotenv
from datetime import datetime, timezone
from uuid import uuid4

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

load_dotenv()

# --- CẤU HÌNH KAFKA (✅ Support Kubernetes) ---
# Trên K8s: kafka:9092 (service name)
# Local dev: localhost:9092
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'localhost:9092')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'binance_live_prices')
KAFKA_USER = os.getenv('KAFKA_USER', 'admin')
KAFKA_PASS = os.getenv('KAFKA_PASS', 'admin123')

# --- CẤU HÌNH MINIO (✅ Support Kubernetes) ---
# Trên K8s: minio:9000 (service name)
# Local dev: localhost:9000
s3_client = boto3.client(
    's3',
    endpoint_url=os.getenv('MINIO_ENDPOINT', 'http://localhost:9000'),
    aws_access_key_id=os.getenv('MINIO_ROOT_USER', os.getenv('MINIO_ACCESS_KEY', 'admin')),
    aws_secret_access_key=os.getenv('MINIO_ROOT_PASSWORD', os.getenv('MINIO_SECRET_KEY', 'password123')),
    config=Config(connect_timeout=3, read_timeout=5, retries={"total_max_attempts": 1}),
)
RAW_BUCKET = 'raw-data'

DEFAULT_COINS = [
    'btcusdt', 'ethusdt', 'bnbusdt', 'solusdt', 'xrpusdt',
    'adausdt', 'dogeusdt', 'trxusdt', 'linkusdt', 'avaxusdt',
    'xlmusdt', 'suiusdt', 'tonusdt', 'hbarusdt', 'shibusdt',
    'ltcusdt', 'dotusdt', 'bchusdt', 'uniusdt', 'nearusdt',
    'aptusdt', 'aaveusdt', 'etcusdt', 'icpusdt', 'filusdt',
    'arbusdt', 'opusdt', 'injusdt', 'atomusdt', 'polusdt',
]
COINS = [
    coin.strip().lower()
    for coin in os.getenv('BINANCE_COINS', ','.join(DEFAULT_COINS)).split(',')
    if coin.strip()
]
streams = '/'.join([f"{coin}@trade" for coin in COINS])
BINANCE_SOCKET = f"wss://stream.binance.com:9443/stream?streams={streams}"

# Khởi tạo Kafka Producer ở chế độ không mật khẩu (PLAINTEXT)
try:
    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        retries=5,
        max_in_flight_requests_per_connection=1,
        linger_ms=10,
    )
    logger.info("✅ Đã kết nối Kafka (Chế độ Plaintext)")
except Exception as e:
    logger.error(f"❌ Lỗi kết nối Kafka: {e}")
    exit(1)

archive = {"binance": [], "quarantine": []}
pending_uploads = {}
archive_lock = threading.Lock()
archive_ready = threading.Event()
stopping = threading.Event()
active_symbols = {coin.upper() for coin in COINS}
last_seen_id = {}
received_counts = {}


def queue_archive(prefix, record):
    with archive_lock:
        buffer = archive[prefix]
        if len(buffer) >= 10_000:
            logger.error("MinIO backlog full for %s; record not archived", prefix)
            return
        buffer.append(record)
        if len(buffer) >= 100:
            archive_ready.set()


def flush_archive():
    for prefix in archive:
        with archive_lock:
            if prefix not in pending_uploads and archive[prefix]:
                stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
                pending_uploads[prefix] = (
                    f"{prefix}/trades_{stamp}_{uuid4().hex}.json", archive[prefix]
                )
                archive[prefix] = []
        if prefix not in pending_uploads:
            continue
        key, records = pending_uploads[prefix]
        try:
            s3_client.put_object(
                Bucket=RAW_BUCKET, Key=key,
                Body=json.dumps(records, allow_nan=False).encode("utf-8"),
                ContentType="application/json",
            )
        except Exception:
            logger.exception("MinIO write failed for %s; batch retained for retry", key)
        else:
            del pending_uploads[prefix]
            logger.info("Archived %d records to %s", len(records), key)


def archive_loop():
    while not stopping.is_set():
        archive_ready.wait(30)
        archive_ready.clear()
        flush_archive()


def decode_trade(message, ingest_time):
    data = json.loads(message)["data"]
    if not isinstance(data, dict) or data.get("e") != "trade":
        raise ValueError("expected a combined trade event")
    symbol = data["s"].upper()
    if symbol not in active_symbols:
        raise ValueError("unexpected symbol")
    price, volume = float(data["p"]), float(data["q"])
    if not all(math.isfinite(value) and value > 0 for value in (price, volume)):
        raise ValueError("price and volume must be finite and positive")
    for field in ("t", "E", "T"):
        if type(data[field]) is not int or not 0 <= data[field] < 2**63:
            raise ValueError(f"invalid integer field {field}")
    if not 0 < data["T"] <= data["E"] <= ingest_time + 60_000:
        raise ValueError("invalid exchange event or trade timestamp")
    return {
        "symbol": symbol, "price": price, "volume": volume,
        "trade_id": data["t"], "timestamp": data["E"], "trade_time": data["T"],
        "ingest_time": ingest_time,
    }


def on_message(ws, message):
    if stopping.is_set():
        return
    ingest_time = time.time_ns() // 1_000_000
    try:
        payload = decode_trade(message, ingest_time)
    except (KeyError, TypeError, ValueError, AttributeError, OverflowError) as exc:
        queue_archive("quarantine", {
            "ingest_time": ingest_time, "error": str(exc), "raw_payload": message,
        })
        logger.warning("Rejected Binance message: %s", exc)
        return

    symbol, trade_id = payload["symbol"], payload["trade_id"]
    previous = last_seen_id.get(symbol, trade_id)
    if trade_id > previous + 1:
        logger.warning("Potential Binance gap for %s: %d to %d", symbol, previous + 1, trade_id - 1)
    last_seen_id[symbol] = max(previous, trade_id)
    received_counts[symbol] = received_counts.get(symbol, 0) + 1
    if received_counts[symbol] % 1000 == 1:
        logger.info("%s received=%d trade_id=%d lag_ms=%d", symbol,
                    received_counts[symbol], trade_id, ingest_time - payload["timestamp"])

    queue_archive("binance", payload)
    try:
        producer.send(KAFKA_TOPIC, key=symbol.encode("utf-8"), value=payload).add_errback(
            lambda exc: logger.error("Kafka delivery failed for %s/%d: %s", symbol, trade_id, exc)
        )
    except Exception:
        logger.exception("Kafka send failed for %s/%d", symbol, trade_id)


def main():
    def stop(*_):
        stopping.set()
        archive_ready.set()
        ws.close()

    connected_at = None

    def opened(_):
        nonlocal connected_at
        connected_at = time.monotonic()
        logger.info("Listening to %d Binance symbols", len(COINS))

    ws = websocket.WebSocketApp(
        BINANCE_SOCKET, on_message=on_message, on_open=opened,
        on_error=lambda _, error: logger.error("Binance WebSocket: %s", error),
    )
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    worker = threading.Thread(target=archive_loop)
    worker.start()
    delay = 1
    try:
        while not stopping.is_set():
            connected_at = None
            ws.run_forever(ping_interval=30, ping_timeout=10)
            if connected_at is not None and time.monotonic() - connected_at >= 60:
                delay = 1
            if not stopping.is_set():
                logger.warning("Binance reconnect in %d seconds", delay)
                stopping.wait(delay)
                delay = min(delay * 2, 60)
    finally:
        stopping.set()
        archive_ready.set()
        worker.join()
        flush_archive()
        flush_archive()
        producer.close(timeout=10)


if __name__ == "__main__":
    main()
