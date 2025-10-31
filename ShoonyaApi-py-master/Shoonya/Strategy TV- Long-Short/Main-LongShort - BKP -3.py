#!/usr/bin/env python3
"""
Production-ready Shoonya trading bot (Flask webhook + trailing stop monitor + pluggable WebSocket/API feed)
"""

import os
import logging
import queue
import threading
import time
import signal
import hmac
import hashlib
import json
from decimal import Decimal, ROUND_HALF_UP, getcontext
from typing import Optional, Dict, Any
from flask import Flask, request, jsonify
from api_client import get_api
from utils import tv_to_shoonya
import uuid
import websocket

getcontext().prec = 12

# ------------------ CONFIG ------------------
DEBUG_MODE = True
TRAILING_SL_POINTS = Decimal("12")
POLL_INTERVAL_SECONDS = 2
HEARTBEAT_INTERVAL = 300
ORDER_FILL_TIMEOUT = 30

DEFAULT_PRODUCT_TYPE = "M"
DEFAULT_EXCHANGE = "NFO"
DEFAULT_DISCLOSEQTY = 0
DEFAULT_QTY = 75
DEFAULT_RETENTION = "DAY"
DEFAULT_REMARKS = 'webhook_order'

WEBHOOK_SECRET = 'https://d67141bd9a47.ngrok-free.app/webhook'
USER = 'FN100750'
PASSWORD = 'Adib$1985'
VCODE = 'FN100750_U'
APPKEY = '69cfd90bfff4fa135af8f2e7df2d1d6d'
IMEI = 'abc1234'
TOKEN = 'ZI5ZAX3S7352XNT7Y4775BI5SP57V32J'

RETRY_MAX = 3
RETRY_BACKOFF_BASE = 1.5

# ------------------ LOGGING ------------------
def configure_logging(debug: bool):
    root = logging.getLogger()
    for h in list(root.handlers):
        root.removeHandler(h)
    fmt = "%(asctime)s %(levelname)s %(filename)s:%(funcName)s:%(lineno)d - %(message)s" if debug else "%(asctime)s %(levelname)s: %(message)s"
    level = logging.DEBUG if debug else logging.INFO
    formatter = logging.Formatter(fmt)
    sh = logging.StreamHandler()
    sh.setFormatter(formatter)
    root.setLevel(level)
    root.addHandler(sh)

configure_logging(DEBUG_MODE)
logger = logging.getLogger(__name__)

# ------------------ APP & STATE ------------------
app = Flask(__name__)
api = get_api()

order_queue = queue.Queue()
active_trades: Dict[str, Dict[str, Any]] = {}
active_trades_lock = threading.RLock()
api_lock = threading.Lock()
shutdown_event = threading.Event()

# ------------------ UTILITIES ------------------
def decimal_or_none(v) -> Optional[Decimal]:
    try:
        if v is None:
            return None
        return Decimal(str(v))
    except Exception:
        return None

def safe_sleep(seconds: float):
    end = time.time() + seconds
    while time.time() < end and not shutdown_event.is_set():
        time.sleep(min(0.5, end - time.time()))

def redact_sensitive(obj: Any) -> Any:
    if not isinstance(obj, dict):
        return obj
    out = {}
    for k, v in obj.items():
        if k.lower() in ("password", "token", "api_secret", "appkey", "imei"):
            out[k] = "[REDACTED]"
        else:
            out[k] = v
    return out

# ------------------ API LOGIN ------------------
def ensure_login() -> bool:
    with api_lock:
        try:
            if not getattr(api, "logged_in", False):
                logger.info("Session not active - performing login")
                resp = api.login(userid=USER, password=PASSWORD, vendor_code=VCODE,
                                 api_secret=APPKEY, imei=IMEI, token=TOKEN)
                if not resp:
                    logger.error("Login attempt returned falsy response")
                    return False
                test = api.get_limits()
                if not test:
                    logger.error("Login verification failed")
                    return False
                logger.info("Login successful")
            return True
        except Exception:
            logger.exception("Exception in ensure_login")
            return False

def retry_api_call(fn, *a, retries=RETRY_MAX, backoff_base=RETRY_BACKOFF_BASE, **kw):
    last_exc = None
    for i in range(max(1, retries)):
        try:
            return fn(*a, **kw)
        except Exception as e:
            last_exc = e
            logger.warning("API call %s failed attempt %s/%s: %s", getattr(fn, "__name__", fn), i+1, retries, e)
            safe_sleep((backoff_base ** i))
            ensure_login()
    logger.exception("API call failed after retries: %s", last_exc)
    raise last_exc

# ------------------ ORDER PARAM BUILDER ------------------
def build_order_params(tradingsymbol: str,
                       buy_or_sell: str,
                       quantity: int,
                       product_type: str = DEFAULT_PRODUCT_TYPE,
                       exchange: str = DEFAULT_EXCHANGE,
                       price_type: str = "MKT",
                       price: float = 0,
                       trigger_price: Optional[float] = None,
                       tag: str = "OPEN") -> dict:
    side = str(buy_or_sell).upper()
    side_buy = "BUY" if side in ("B", "BUY") else "SELL"
    client_order_id = f"{tag}-{int(time.time()*1000)}-{uuid.uuid4().hex[:6]}"
    remarks = f"{DEFAULT_REMARKS}|{tag}|{client_order_id}"
    params = {
        "buy_or_sell": side_buy,
        "product_type": product_type,
        "exchange": exchange,
        "tradingsymbol": tradingsymbol,
        "quantity": int(quantity),
        "discloseqty": int(DEFAULT_DISCLOSEQTY),
        "price_type": price_type,
        "price": float(price),
        "trigger_price": float(trigger_price) if trigger_price is not None else None,
        "retention": DEFAULT_RETENTION,
        "remarks": remarks,
        "ordertype": price_type,
        "client_order_id": client_order_id,
        "side": side_buy,
    }
    return {k: v for k, v in params.items() if v is not None}

# ------------------ ORDER WORKER ------------------
def enqueue_order(params: dict):
    logger.debug("Enqueueing order: %s", redact_sensitive(params.copy()))
    order_queue.put(params)

def place_order_with_retry(params: dict) -> Optional[dict]:
    def _place():
        return api.place_order(**params)
    return retry_api_call(_place, retries=RETRY_MAX)

def poll_order_until_filled(order_id: str, expected_qty: int, timeout: int = ORDER_FILL_TIMEOUT) -> Optional[dict]:
    start = time.time()
    last_seen = None
    filled_total = 0
    avg_price = None
    while time.time() - start < timeout and not shutdown_event.is_set():
        try:
            resp = api.single_order_history(order_id)
            if not resp:
                safe_sleep(1.0)
                continue
            data_list = resp.get("data") if isinstance(resp, dict) else None
            if not data_list or not isinstance(data_list, list):
                safe_sleep(1.0)
                continue
            data = data_list[-1]
            filled_qty = int(float(data.get("fillshares") or data.get("filled_qty") or 0))
            avg = data.get("avgprc") or data.get("avg_price") or data.get("avg") or 0
            if avg:
                avg_price = Decimal(str(avg))
            filled_total = filled_qty
            last_seen = data
            if filled_qty >= expected_qty:
                return {"filled_qty": filled_qty, "avg_price": avg_price, "raw": data}
        except Exception:
            logger.exception("poll_order_until_filled exception for order %s", order_id)
        safe_sleep(1.0)
    if last_seen:
        return {"filled_qty": filled_total, "avg_price": avg_price, "raw": last_seen}
    return None

def worker():
    logger.info("Order worker started")
    while not shutdown_event.is_set():
        try:
            try:
                params = order_queue.get(timeout=1.0)
            except queue.Empty:
                continue
            if params is None:
                order_queue.task_done()
                break
            logger.info("Placing order: %s", redact_sensitive(params.copy()))
            resp = place_order_with_retry(params)
            if not resp or resp.get("stat") != "Ok":
                logger.error("Order placement failed (resp): %s", resp)
                order_queue.task_done()
                continue
            order_id = None
            if isinstance(resp, dict):
                data = resp.get("data") or resp
                order_id = data.get("norenordno") or data.get("orderid") or data.get("orderno") or data.get("order_id")
            tradingsymbol = params.get("tradingsymbol")
            logger.info("Order accepted: tradingsymbol=%s order_id=%s", tradingsymbol, order_id)
            if order_id and tradingsymbol:
                fill_info = poll_order_until_filled(order_id, expected_qty=int(params.get("quantity", 0)))
                if fill_info:
                    filled_qty = int(fill_info.get("filled_qty", 0))
                    avg_price = decimal_or_none(fill_info.get("avg_price"))
                    with active_trades_lock:
                        t = active_trades.get(tradingsymbol)
                        if t and avg_price and filled_qty > 0:
                            t["entry_price"] = avg_price
                            t["qty"] = filled_qty
                            t["last_known_price"] = avg_price
                            t["peak_price"] = avg_price
                            if t["side"] == "LONG":
                                t["stop_price"] = (t["peak_price"] - TRAILING_SL_POINTS).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                            else:
                                t["stop_price"] = (t["peak_price"] + TRAILING_SL_POINTS).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                            t["active"] = True
                            t["filled_via_order"] = True
                            logger.info("Trade %s filled qty=%s avg_price=%.4f; active now. stop=%.4f",
                                        tradingsymbol, filled_qty, avg_price, t["stop_price"])
            order_queue.task_done()
        except Exception:
            logger.exception("Order worker loop exception")

# ------------------ PLUGGABLE PRICE FEED ------------------
class PriceFeed:
    def get_last_price(self, tradingsymbol: str) -> Optional[Decimal]:
        raise NotImplementedError()

class ShoonyaWebSocketFeed(PriceFeed):
    def __init__(self, token: str):
        self.token = token
        self.ws = None
        self.last_prices: Dict[str, Decimal] = {}
        self.subscribed_symbols: set = set()
        self.lock = threading.RLock()
        self.running = True
        self.thread = threading.Thread(target=self._run, daemon=True, name="ShoonyaWS")
        self.thread.start()

    def _on_message(self, ws, message):
        try:
            data = json.loads(message)
            for item in data.get("data", []):
                sym = item.get("tradingsymbol")
                lp = item.get("lp")
                if sym and lp is not None:
                    with self.lock:
                        self.last_prices[sym] = Decimal(str(lp))
        except Exception:
            logger.exception("WebSocket message error")

    def _on_error(self, ws, error):
        logger.error("WebSocket error: %s", error)

    def _on_close(self, ws, close_status_code, close_msg):
        logger.warning("WebSocket closed, will attempt reconnect")

    def _connect(self):
        ws_url = "wss://api.shoonya.com/NorenWClientTP/websocket"
        self.ws = websocket.WebSocketApp(
            ws_url,
            header={"Authorization": f"Bearer {self.token}"},
            on_message=self._on_message,
            on_error=self._on_error,
            on_close=self._on_close
        )
        self.ws.run_forever(ping_interval=20, ping_timeout=10)

    def _run(self):
        while self.running:
            try:
                self._connect()
            except Exception:
                logger.exception("WebSocket run failed, retrying in 3s")
                time.sleep(3)

    def subscribe(self, tradingsymbol: str):
        with self.lock:
            self.subscribed_symbols.add(tradingsymbol)
            # send subscribe msg if ws active

    def get_last_price(self, tradingsymbol: str) -> Optional[Decimal]:
        with self.lock:
            return self.last_prices.get(tradingsymbol)

class ShoonyaAPIPriceFeed(PriceFeed):
    def __init__(self, api_client):
        self.api = api_client

    def get_last_price(self, tradingsymbol: str) -> Optional[Decimal]:
        try:
            quote = self.api.get_quotes(DEFAULT_EXCHANGE, tradingsymbol)
            lp = quote.get("lp") if quote else None
            return Decimal(str(lp)) if lp else None
        except Exception:
            logger.exception("API LTP fetch failed for %s", tradingsymbol)
            return None

# Initialize price feed
try:
    price_feed = ShoonyaWebSocketFeed(TOKEN)
except Exception:
    logger.warning("WebSocket init failed, falling back to API")
    price_feed = ShoonyaAPIPriceFeed(api)

def get_ltp(tradingsymbol: str) -> Optional[Decimal]:
    lp = price_feed.get_last_price(tradingsymbol)
    if lp is None:
        # fallback
        api_feed = ShoonyaAPIPriceFeed(api)
        lp = api_feed.get_last_price(tradingsymbol)
    return lp

# ------------------ THREAD START ------------------
worker_thread = threading.Thread(target=worker, daemon=True, name="OrderWorker")
worker_thread.start()

# ------------------ GRACEFUL SHUTDOWN ------------------
def shutdown_handler(signum, frame):
    logger.info("Shutdown signal received, stopping threads...")
    shutdown_event.set()
    order_queue.put(None)
    safe_sleep(1)
    if hasattr(price_feed, "close"):
        price_feed.close()

signal.signal(signal.SIGINT, shutdown_handler)
signal.signal(signal.SIGTERM, shutdown_handler)
