#!/usr/bin/env python3
"""
Production-ready Shoonya trading bot (Flask webhook + trailing stop monitor)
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
import math
from decimal import Decimal, ROUND_HALF_UP, getcontext
from typing import Optional, Dict, Any
from flask import Flask, request, jsonify
from api_client import get_api
from utils import parse_payload, tv_to_shoonya
import re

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


DEFAULT_trigger_price = None
DEFAULT_retention = "DAY"
DEFAULT_remarks = 'webhook_order'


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
                safe_sleep(ORDER_POLL_INTERVAL)
                continue

            # Shoonya returns {"stat": "Ok", "data": [ {...}, {...} ]}
            data_list = resp.get("data") if isinstance(resp, dict) else None
            if not data_list or not isinstance(data_list, list):
                safe_sleep(ORDER_POLL_INTERVAL)
                continue

            data = data_list[-1]  # get latest record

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

        safe_sleep(ORDER_POLL_INTERVAL)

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
                order_id = (
                    data.get("norenordno") or
                    data.get("orderid") or
                    data.get("orderno") or
                    data.get("order_id")
                )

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
                        if t:
                            if avg_price and filled_qty > 0:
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
                    # Try fetching LTP up to 2 times
                    for attempt in range(2):
                        last_price = get_ltp(sym, exchange="NFO")
                        if last_price is not None:
                            break
                        safe_sleep(0.5)  # tiny retry

                    if last_price is None:
                        logger.warning(
                            "LTP unavailable for %s, using last known price %.2f",
                            sym, t.get("last_known_price", 0)
                        )
                        last_price = t.get("last_known_price")
                        if last_price is None:
                            continue  # skip if even last_known_price missing

                    t["last_known_price"] = last_price
                    side = t.get("side")
                    stop_price = t.get("stop_price")
                    peak_price = t.get("peak_price")

                    # Update peak and trailing stop
                    if side == "LONG" and last_price > peak_price:
                        t["peak_price"] = last_price
                        t["stop_price"] = (last_price - TRAILING_SL_POINTS).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                    elif side == "SHORT" and last_price < peak_price:
                        t["peak_price"] = last_price
                        t["stop_price"] = (last_price + TRAILING_SL_POINTS).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

                    # Check stop
                    if side == "LONG" and last_price <= stop_price:
                        logger.info("LONG Stop hit for %s at %.2f", sym, last_price)
                        params = t.get("exit_order_params") or {"tradingsymbol": sym, "buy_or_sell": "SELL", "quantity": t.get("qty", 0)}
                        enqueue_order(params)
                        t["active"] = False
                    elif side == "SHORT" and last_price >= stop_price:
                        logger.info("SHORT Stop hit for %s at %.2f", sym, last_price)
                        params = t.get("exit_order_params") or {"tradingsymbol": sym, "buy_or_sell": "BUY", "quantity": t.get("qty", 0)}
                        enqueue_order(params)
                        t["active"] = False

        except Exception:
            logger.exception("Trailing SL monitor exception")

        safe_sleep(POLL_INTERVAL_SECONDS)

# ------------------ SIGNAL PROCESSOR ------------------
def verify_webhook_signature(data, signature):
    if not WEBHOOK_SECRET or not signature:
        return False
    computed = hmac.new(WEBHOOK_SECRET.encode(), data, hashlib.sha256).hexdigest()
    return hmac.compare_digest(signature, computed)

# @app.route("/webhook", methods=["POST"])
# def process_signal():
    # raw_data = request.data
    # signature = request.headers.get("X-SHOONYA-SIGNATURE")
    # if not verify_webhook_signature(raw_data, signature):
    #     logger.warning("Webhook signature mismatch!")
    #     return jsonify({"status": "error", "reason": "invalid signature"}), 403
@app.route("/webhook", methods=["POST"])
def process_signal():
    try:
        # Decode bytes safely
        raw_data = request.data
        if isinstance(raw_data, (bytes, bytearray)):
            raw_data = raw_data.decode("utf-8").strip()

        payload = json.loads(raw_data)

        # Extract ticker
        ticker = payload.get("underlying") or payload.get("symbol")
        if not ticker:
            return jsonify({"status": "error", "reason": "missing ticker"}), 400

        tradingsymbol = tv_to_shoonya(ticker)

        # Determine action
        action = payload.get("action") or payload.get("side")
        if not action:
            return jsonify({"status": "error", "reason": "missing action"}), 400
        action = action.upper()
        side = "LONG" if action in ("BUY", "LONG") else "SHORT"

        qty = int(payload.get("quantity", DEFAULT_QTY))  # default qty if not provided
        if qty <= 0:
            return jsonify({"status": "error", "reason": "invalid qty"}), 400

        price_type = "MKT"
        price = 0

        stop_loss_hit = payload.get("stop_loss_hit", False)  # optional flag if needed

        with active_trades_lock:
            existing = active_trades.get(tradingsymbol)

            # Determine final order quantity
            if existing and existing.get("active"):
                existing_side = existing.get("side")
                if existing_side == side:
                    # Same direction → do nothing
                    logger.info("Signal same as active trade (%s), no action for %s", side, tradingsymbol)
                    return jsonify({"status": "ok"}), 200
                else:
                    # Opposite signal, active trade exists → double quantity
                    final_qty = existing["qty"] * 2
                    # Mark old trade inactive
                    existing["active"] = False
                    new_trade_qty = final_qty // 2
            else:
                # No active trade or stop-loss hit → normal quantity
                final_qty = qty
                new_trade_qty = qty

            # Update active_trades with new trade
            active_trades[tradingsymbol] = {
                "side": side,
                "qty": new_trade_qty,
                "price_type": price_type,
                "entry_price": None,
                "active": True,
            }

            # Enqueue the order
            enqueue_order({
                "buy_or_sell": "B" if side == "LONG" else "S",
                "product_type": DEFAULT_PRODUCT_TYPE,
                "exchange": DEFAULT_EXCHANGE,
                "tradingsymbol": tradingsymbol,
                "quantity": final_qty,
                "discloseqty": DEFAULT_DISCLOSEQTY,
                "price_type": price_type,
                "price": price,
                "trigger_price": DEFAULT_trigger_price,
                "retention": DEFAULT_retention,
                "remarks": DEFAULT_remarks,
            })

        logger.info("Signal processed: %s %s qty=%s", action, tradingsymbol, final_qty)
        return jsonify({"status": "ok"}), 200

    except json.JSONDecodeError:
        logger.exception("Invalid JSON received")
        return jsonify({"status": "error", "reason": "invalid JSON"}), 400
    except Exception:
        logger.exception("Error processing webhook")
        return jsonify({"status": "error"}), 500



# ------------------ HEARTBEAT ------------------
def heartbeat():
    logger.info("Heartbeat thread started")
    while not shutdown_event.is_set():
        logger.info("Bot heartbeat: active trades=%s", list(active_trades.keys()))
        safe_sleep(HEARTBEAT_INTERVAL)

# ------------------ SHUTDOWN ------------------
def _shutdown(signum, frame):
    logger.info("Signal %s received, shutting down...", signum)
    shutdown_event.set()
    try:
        order_queue.put_nowait(None)
    except Exception:
        pass
    worker_thread.join(timeout=10)
    trailing_thread.join(timeout=10)
    heartbeat_thread.join(timeout=10)
    logger.info("All threads exited. Shutdown complete.")

signal.signal(signal.SIGINT, _shutdown)
signal.signal(signal.SIGTERM, _shutdown)

# ------------------ MAIN ------------------
if __name__ == "__main__":
    logger.info("Starting Shoonya trading bot")
    ensure_login()
    worker_thread = threading.Thread(target=worker, name="OrderWorker", daemon=True)
    trailing_thread = threading.Thread(target=monitor_trailing_sl, name="TrailingStop", daemon=True)
    heartbeat_thread = threading.Thread(target=heartbeat, name="Heartbeat", daemon=True)
    worker_thread.start()
    trailing_thread.start()
    heartbeat_thread.start()
    app.run(host="0.0.0.0", port=8000, debug=False)
