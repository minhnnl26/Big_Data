import json
import logging
import websocket

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(message)s')
logger = logging.getLogger(__name__)

# 1. Danh sách các cặp tiền bạn muốn theo dõi (viết thường)
COINS = ['btcusdt', 'ethusdt', 'bnbusdt', 'solusdt', 'xrpusdt']
received_one_event = False

# 2. Tạo đường link Combined Stream tự động
streams = '/'.join([f"{coin}@trade" for coin in COINS])
BINANCE_SOCKET = f"wss://stream.binance.com:9443/stream?streams={streams}"

def on_message(ws, message):
    global received_one_event

    if received_one_event:
        return

    try:
        raw_message = json.loads(message)
        
        # Vì dùng luồng kết hợp, dữ liệu thật nằm trong key 'data'
        data = raw_message.get('data') 
        
        if data:
            received_one_event = True

            # Chỉ test đọc dữ liệu: không gửi Kafka, không ghi MinIO.
            logger.info("Đã nhận 1 event đầy đủ từ Binance:")
            print(json.dumps(data, ensure_ascii=False, indent=2, sort_keys=True))
            print("\nCác trường nhận được:")
            for key, value in data.items():
                print(f"- {key}: {value!r} ({type(value).__name__})")

            # Đóng ngay sau event đầu tiên để test không chạy vô hạn.
            ws.close()
            
    except Exception as e:
        logger.error(f"Lỗi phân tích JSON: {e}")

def on_error(ws, error): logger.error(f"Lỗi: {error}")
def on_close(ws, close_status_code, close_msg): logger.info("Đã đóng kết nối.")
def on_open(ws): logger.info(f"🟢 Đang lắng nghe các luồng: {streams}")

if __name__ == "__main__":
    ws = websocket.WebSocketApp(
        BINANCE_SOCKET, on_open=on_open, on_message=on_message, 
        on_error=on_error, on_close=on_close
    )
    ws.run_forever()
