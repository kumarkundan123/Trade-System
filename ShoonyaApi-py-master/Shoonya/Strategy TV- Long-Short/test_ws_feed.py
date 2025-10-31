#!/usr/bin/env python3
"""
Minimal Shoonya WebSocket feed test script
"""

import json
import logging
import threading
import time
import websocket

# ------------------ CONFIG ------------------
TOKEN = "ZI5ZAX3S7352XNT7Y4775BI5SP57V32J"  # Your Shoonya API token
EXCHANGE = "NFO"
TEST_SYMBOLS = ["NIFTY251028P26200"]  # TV symbols
SYMBOL_TO_TOKEN = {"NIFTY251028P26200": "59034"}  # Example mapping; use searchscrip to resolve

# ------------------ LOGGING ------------------
logging.basicConfig(level=logging.DEBUG,
                    format="%(asctime)s %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

# ------------------ WEBSOCKET ------------------
def on_message(ws, message):
    try:
        data = json.loads(message)
        tsym = data.get("ts") or data.get("symbol")
        lp = data.get("lp")
        if tsym and lp:
            logger.info("FEED UPDATE: %s", data)
    except Exception:
        logger.exception("Error processing feed message")

def on_error(ws, error):
    logger.error("WebSocket error: %s", error)

def on_close(ws, close_status_code, close_msg):
    logger.warning("WebSocket closed: %s %s", close_status_code, close_msg)

def on_open(ws):
    logger.info("WebSocket OPEN callback triggered")
    for tsym in TEST_SYMBOLS:
        token = SYMBOL_TO_TOKEN.get(tsym)
        if token:
            sub_msg = {"t": "t", "tk": token}
            ws.send(json.dumps(sub_msg))
            logger.info("Subscribed %s|%s", EXCHANGE, token)

def start_ws():
    ws_url = "wss://api.shoonya.com/NorenWSTP/"
    ws = websocket.WebSocketApp(
        ws_url,
        header={"Authorization": f"Bearer {TOKEN}"},
        on_open=on_open,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close
    )
    ws.run_forever(ping_interval=20, ping_timeout=10)

# ------------------ MAIN ------------------
if __name__ == "__main__":
    logger.info("Starting Shoonya WebSocket feed test...")
    t = threading.Thread(target=start_ws, daemon=True)
    t.start()

    # Run for 60 seconds to collect feed messages
    try:
        time.sleep(60)
    except KeyboardInterrupt:
        logger.info("Interrupted by user. Exiting...")
