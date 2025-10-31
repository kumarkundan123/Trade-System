#!/usr/bin/env python3
"""
Production-ready Shoonya trading bot with WebSocket feed support.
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
import uuid
from decimal import Decimal, ROUND_HALF_UP, getcontext
from typing import Optional, Dict, Any
from flask import Flask, request, jsonify

# Shoonya API client import (assume correct package is installed)
from api_client import get_api
from utils import parse_payload, tv_to_shoonya

getcontext().prec = 12

# ------------------ CONFIG ------------------
DEBUG_MODE = True
DEBUG_LOG_FILE = None
TRAILING_SL_POINTS = Decimal("12")
POLL_INTERVAL_SECONDS = 2
HEARTBEAT_INTERVAL = 300
ORDER_POLL_INTERVAL = 1.0
ORDER_FILL_TIMEOUT = 30

DEFAULT_PRODUCT_TYPE = "M"
DEFAULT_EXCHANGE = "NFO"
DEFAULT_DISCLOSEQTY = 0
DEFAULT_QTY = 75
DEFAULT_TRIGGER_PRICE = None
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
    if debug and DEBUG_LOG_FILE:
        try:
            from logging.handlers import RotatingFileHandler
            fh = RotatingFileHandler(DEBUG_LOG_FILE, maxBytes=5_000_000, backupCount=3)
            fh.setFormatter(formatter)
            root.addHandler(fh)
        except Exception:
            root.exception("Failed to set file handler for logging")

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

# WebSocket feed state
ws_feed_thread = None
ws_feed_stop_event = threading.Event()
feed_tokens: Dict[str, str] = {}  # map TV symbol -> Shoonya token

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
    buy_or_sell = "B" if str(side).strip().upper() in ("B", "BUY", "LONG") else "S"

    client_order_id = f"{tag}-{int(time.time()*1000)}-{uuid.uuid4().hex[:6]}"
    remarks = f"{DEFAULT_REMARKS}|{tag}|{client_order_id}"

    params = {
        "buy_or_sell": buy_or_sell,
        "product_type": product_type,
        "exchange": exchange,
        "tradingsymbol": tradingsymbol,
        "quantity": int(quantity),
        "discloseqty": int(DEFAULT_DISCLOSEQTY),
        "price_type": price_type,
        "price": float(price),
        "trigger_price": float(trigger_price) if trigger_price is not None else None,
        "retention": DEFAULT_RETENTION,
        "remarks": remarks      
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

def poll_order_until_filled(order_id: str, expected_qty: int, timeout: int = 30) -> Optional[dict]:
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
            if tradingsymbol:
                with active_trades_lock:
                    t = active_trades.get(tradingsymbol)
                    if t:
                        t["pending_order_id"] = order_id
                        t["pending_order_params"] = params
                        t["order_submitted_at"] = time.time()
                        t["active"] = False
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

# ------------------ TRAILING STOP MONITOR ------------------
token_cache = {}

def get_ltp(tradingsymbol: str, exchange: str = "NFO") -> Optional[Decimal]:
    try:
        token = token_cache.get(tradingsymbol)
        if not token:
            scrip = api.searchscrip(exchange=exchange, searchtext=tradingsymbol)
            if not scrip or "values" not in scrip or len(scrip["values"]) == 0:
                return None
            token = scrip["values"][0]["token"]
            token_cache[tradingsymbol] = token
        quote = api.get_quotes(exchange, token)
        if not quote or "data" not in quote:
            return None
        lp = quote["data"].get("lp")
        return Decimal(str(lp)) if lp is not None else None
    except Exception:
        logger.exception("Failed to fetch LTP for %s", tradingsymbol)
        return None

def monitor_trailing_sl():
    logger.info("Trailing stop monitor started")
    while not shutdown_event.is_set():
        try:
            with active_trades_lock:
                for sym, t in active_trades.items():
                    if not t.get("active") or "entry_price" not in t:
                        continue
                    last_price = None
                    for attempt in range(2):
                        last_price = get_ltp(sym, exchange="NFO")
                        if last_price is not None:
                            break
                        safe_sleep(0.5)
                    if last_price is None:
                        last_price = t.get("last_known_price")
                        if last_price is None:
                            continue
                    t["last_known_price"] = last_price
                    side = t.get("side")
                    stop_price = t.get("stop_price")
                    peak_price = t.get("peak_price")
                    if side == "LONG" and last_price > peak_price:
                        t["peak_price"] = last_price
                        t["stop_price"] = (last_price - TRAILING_SL_POINTS).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                    elif side == "SHORT" and last_price < peak_price:
                        t["peak_price"] = last_price
                        t["stop_price"] = (last_price + TRAILING_SL_POINTS).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                    if side == "LONG" and last_price <= stop_price:
                        logger.info("LONG Stop hit for %s at %.2f", sym, last_price)
                        params = build_order_params(sym, "SELL", t.get("qty", 0), tag="STOP")
                        enqueue_order(params)
                        t["active"] = False
                    elif side == "SHORT" and last_price >= stop_price:
                        logger.info("SHORT Stop hit for %s at %.2f", sym, last_price)
                        params = build_order_params(sym, "BUY", t.get("qty", 0), tag="STOP")
                        enqueue_order(params)
                        t["active"] = False
        except Exception:
            logger.exception("Trailing SL monitor exception")
        safe_sleep(POLL_INTERVAL_SECONDS)

# ------------------ WEBSOCKET FEED ------------------
import websocket

def ws_feed_worker(symbols: list):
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
        for tsym in symbols:
            token = feed_tokens.get(tsym)
            if token:
                sub_msg = {"t": "t", "tk": token}
                ws.send(json.dumps(sub_msg))
                logger.info("Subscribed %s|%s", DEFAULT_EXCHANGE, token)

    ws_url = "wss://api.shoonya.com/NorenWSTP/"
    while not ws_feed_stop_event.is_set():
        try:
            ws = websocket.WebSocketApp(
                ws_url,
                header={"Authorization": f"Bearer {TOKEN}"},
                on_open=on_open,
                on_error=on_error,
                on_close=on_close,
                on_message=on_message
            )
            ws.run_forever(ping_interval=20, ping_timeout=10)
        except Exception:
            logger.exception("WebSocket reconnecting after exception")
            safe_sleep(3.0)

def start_ws_feed(symbol_list):
    global ws_feed_thread
    ws_feed_stop_event.clear()
    ws_feed_thread = threading.Thread(target=ws_feed_worker, args=(symbol_list,), daemon=True)
    ws_feed_thread.start()

# ------------------ WEBHOOK ------------------
@app.route("/webhook", methods=["POST"])
def webhook_handler():
    try:
        payload = parse_payload(request.get_json(force=True))
        tv_symbol = payload.get("underlying")
        side = payload.get("side")
        qty = DEFAULT_QTY
        # price = payload.get("price", 0)
        print(f"Received webhook: {payload}")
        print(f"tv symbol: {tv_symbol}")
        tsym = tv_to_shoonya(tv_symbol)
        scrip_res = api.searchscrip(exchange=DEFAULT_EXCHANGE, searchtext=tsym)
        if not scrip_res or not scrip_res.get("values"):
            return jsonify({"stat": "error", "reason": f"Cannot resolve symbol {tsym}"}), 400
        token = scrip_res["values"][0]["token"]
        feed_tokens[tv_symbol] = token
        params = build_order_params(scrip_res["values"][0]["tsym"], side, qty)
        enqueue_order(params)
        with active_trades_lock:
            active_trades[scrip_res["values"][0]["tsym"]] = {
                "side": "LONG" if side.upper() == "BUY" else "SHORT",
                "qty": qty,
                "entry_price": None,
                "active": False,
                "pending_order_params": params
            }
        return jsonify({"stat": "ok", "queued_order": params})
    except Exception:
        logger.exception("Webhook handler exception")
        return jsonify({"stat": "error", "reason": "exception"}), 500

# ------------------ MAIN ------------------
def main():
    ensure_login()

    # Start background threads
    threading.Thread(target=worker, daemon=True).start()
    threading.Thread(target=monitor_trailing_sl, daemon=True).start()

    # Test feed subscription for TV -> Shoonya symbols
    sample_tv_symbols = ["NIFTY251028P26100"]
    for tv_sym in sample_tv_symbols:
        scripname = tv_to_shoonya(tv_sym)
        res = api.searchscrip(exchange=DEFAULT_EXCHANGE, searchtext=scripname)
        if res and res.get("values"):
            token = res["values"][0]["token"]
            feed_tokens[tv_sym] = token
    start_ws_feed(sample_tv_symbols)

    app.run(host="0.0.0.0", port=8000)

# ------------------ SIGNAL HANDLING ------------------
def handle_exit(signum, frame):
    logger.warning("Shutdown signal received")
    shutdown_event.set()
    ws_feed_stop_event.set()
    if ws_feed_thread:
        ws_feed_thread.join(timeout=5.0)
    logger.info("Exiting main process")
    os._exit(0)

signal.signal(signal.SIGINT, handle_exit)
signal.signal(signal.SIGTERM, handle_exit)

if __name__ == "__main__":
    main()
