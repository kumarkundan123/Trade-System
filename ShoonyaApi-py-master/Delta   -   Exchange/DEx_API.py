from DEx_CRED import *
import time, hashlib, hmac, requests, json
import websocket
import threading

class DeltaTrader:
    def __init__(self):
        self.base_url = base_url
        self.ws_url =  ws_url # "wss://production-esocket.india.delta.exchange"
        self.best_bid = None
        self.best_ask = None
        self.product_id = 27  # BTCUSD
        self.tick_size = 0.5
        self.ws = None
        
    def generate_signature(self, secret, msg: str):
        return hmac.new(secret.encode(), msg.encode(), hashlib.sha256).hexdigest()
    
    def on_message(self, ws, message):
        try:
            data = json.loads(message)
            if data.get('type') == 'l1_orderbook' and data.get('symbol') == 'BTCUSD':
                self.best_bid = float(data.get('best_bid', 0))
                self.best_ask = float(data.get('best_ask', 0))
                print(f"Live Prices - Bid: {self.best_bid}, Ask: {self.best_ask}")
        except Exception as e:
            print(f"Error processing message: {e}")
    
    def on_error(self, ws, error):
        print(f"WebSocket error: {error}")
    
    def on_close(self, ws, close_status_code, close_msg):
        print("WebSocket connection closed")
    
    def on_open(self, ws):
        print("WebSocket connected")
        subscribe_msg = {
            "type": "subscribe",
            "payload": {
                "channels": [{"name": "l1_orderbook", "symbols": ["BTCUSD"]}]
            }
        }
        ws.send(json.dumps(subscribe_msg))
        print("Subscribed to BTCUSD live prices")
    
    def start_websocket(self):
        self.ws = websocket.WebSocketApp(self.ws_url, on_message=self.on_message, on_error=self.on_error, on_close=self.on_close, on_open=self.on_open)
        ws_thread = threading.Thread(target=self.ws.run_forever)
        ws_thread.daemon = True
        ws_thread.start()
        
        print("Waiting for live price data...")
        while self.best_bid is None or self.best_ask is None:
            time.sleep(0.1)
        print("Live price data received!")
    
    def place_limit_order(self, side, size=1):
        if self.best_bid is None or self.best_ask is None:
            return None
        
        limit_price = (self.best_bid + self.tick_size) if side == "buy" else (self.best_ask - self.tick_size)
        
        method, timestamp, path = "POST", str(int(time.time())), "/v2/orders"
        body = json.dumps({"product_id": self.product_id, "size": size, "side": side, "order_type": "limit_order", "limit_price": str(limit_price)})
        signature = self.generate_signature(api_secret, method + timestamp + path + body)
        
        headers = {"api-key": api_key, "timestamp": timestamp, "signature": signature, "Content-Type": "application/json"}
        
        response = requests.post(self.base_url + path, headers=headers, data=body, timeout=10)
        print(f"{side.upper()} Order - Price: {limit_price}, Status: {response.status_code}")
        return response.json() if response.status_code == 200 else None
