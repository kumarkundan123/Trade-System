#!/usr/bin/env python3
# Main_LongShort_production.py  (modified to use feed_service.py)

import os
import signal
import threading
import time
import logging
from decimal import Decimal, InvalidOperation
from typing import Dict, Optional, Any, Tuple, Set
from flask import Flask, request, jsonify
from datetime import datetime
from api_client import get_api   # must exist and return authenticated client
from utils import tv_to_shoonya  # must exist
from threading import Lock

# ---------------- CONFIGURATION (unchanged names/values) ----------------
DEFAULT_EXCHANGE = os.environ.get("SHOONYA_DEFAULT_EXCHANGE", "NFO")
TRAILING_SL_DEFAULT = Decimal(os.environ.get("TRAILING_SL_DEFAULT", "12"))
STABLE_WAIT = float(os.environ.get("SHOONYA_STABLE_WAIT", "8.0"))
FALLBACK_STALE_SECS = float(os.environ.get("FALLBACK_STALE_SECS", "3.0"))
WATCHDOG_PERIOD = int(os.environ.get("WATCHDOG_PERIOD", "5"))
TICK_STALE_SECONDS = float(os.environ.get("TICK_STALE_SECONDS", "30.0"))
MIN_RESTART_BACKOFF = float(os.environ.get("MIN_RESTART_BACKOFF", "1.0"))
MAX_RESTART_BACKOFF = float(os.environ.get("MAX_RESTART_BACKOFF", "60.0"))

USER = os.environ.get("SHOONYA_USER", "FN100750")
PASSWORD = os.environ.get("SHOONYA_PASSWORD", 'Adib$1985')
VCODE = os.environ.get("SHOONYA_VCODE", "FN100750_U")
APPKEY = os.environ.get("SHOONYA_APPKEY", '69cfd90bfff4fa135af8f2e7df2d1d6d')
IMEI = os.environ.get("SHOONYA_IMEI", "abc1234")
TOKEN = os.environ.get("SHOONYA_TOKEN", 'ZI5ZAX3S7352XNT7Y4775BI5SP57V32J')

LOG_LEVEL = logging.INFO if os.environ.get("DEBUG") is None else logging.DEBUG

# ---------------- LOGGING ----------------
logging.basicConfig(level=LOG_LEVEL,
                    format="%(asctime)s %(levelname)s %(name)s:%(funcName)s:%(lineno)d - %(message)s")
logger = logging.getLogger("MainLongShort")

# ---------------- GLOBALS ----------------
api = None  # will be set in main()

trade_lock = Lock()
last_trade_time: Dict[str, float] = {}

# Thread-safe maps and locks (these are passed into feed_service)
feed_tokens: Dict[str, str] = {}
feed_tokens_lock = threading.RLock()
token_to_tv: Dict[str, str] = {}
token_to_tv_lock = threading.RLock()
subscribed_set: Set[Tuple[str, str]] = set()
subscribed_set_lock = threading.RLock()
live_prices: Dict[str, Decimal] = {}
live_prices_lock = threading.RLock()
last_tick_time: Dict[str, float] = {}
last_tick_lock = threading.RLock()
active_trades: Dict[str, Dict[str, Any]] = {}
active_trades_lock = threading.RLock()

# Feed control
feed_thread: Optional[threading.Thread] = None
feed_thread_stop = threading.Event()
feed_last_global = {'value': None}   # mutable container for sharing with feed_service
ws_ready_event = threading.Event()

# Flask
app = Flask(__name__)

# ---------------- HELPERS & Business Logic (UNCHANGED) ----------------
def safe_decimal(v) -> Optional[Decimal]:
    try:
        return Decimal(str(v))
    except (InvalidOperation, TypeError, ValueError):
        return None

def safe_sleep(seconds: float):
    try:
        time.sleep(seconds)
    except Exception:
        pass

def normalize_to_long_short(side: Optional[str]) -> str:
    if side is None:
        return "SHORT"
    s = str(side).strip().upper()
    return "LONG" if s in ("LONG", "BUY", "B") else "SHORT"

def get_qty_for_symbol(tv_sym: str) -> int:
    return int(os.environ.get("DEFAULT_QTY", "75"))

def can_trade(symbol, cooldown=3):
    now = time.time()
    if symbol in last_trade_time and now - last_trade_time[symbol] < cooldown:
        return False
    last_trade_time[symbol] = now
    return True

def is_position_open(symbol, side=None):
    try:
        positions = api.get_positions()
        for p in positions:
            if p['tradingsymbol'] == symbol:
                if side:
                    return float(p['netqty']) != 0 and (
                        (side == 'LONG' and float(p['netqty']) > 0) or
                        (side == 'SHORT' and float(p['netqty']) < 0)
                    )
                return float(p['netqty']) != 0
        return False
    except Exception:
        logger.exception("Position check failed for %s", symbol)
        return False

# Price fetchers and order placeholders — unchanged (kept as in your original file)
# ... (place_market_order, place_sl_order, place_reentry_order, get_ltp, get_price_by_token)
# For brevity here I will reuse your existing functions (they remain exactly the same).
# Copy your previously defined get_ltp, get_price_by_token, place_market_order, place_sl_order, place_reentry_order here.
# (In your actual file, these remain unchanged — I didn't rewrite their logic.)

# ---------------- TRAILING SL LOGIC (UNCHANGED) ----------------
# Copy check_trailing_sl_and_reentry, sync_active_trades, _handle_sl_hit here exactly as you had them.
# (They will be called by feed_service via the shared['check_trailing_sl_and_reentry'] callback.)

# ---------------- SUBSCRIBE / UNSUBSCRIBE (UNCHANGED) ----------------
# Keep _register_feed_token, _unregister_feed_token_by_token, subscribe_token, unsubscribe_token as in your original file.

# ---------------- WEBSOCKET CALLBACKS (main kept lightweight) ----------------
# We no longer run the websocket here directly; feed_service will call on_tick-like behavior and update the shared maps.
# However we keep the same on_tick function for compatibility (not used directly by feed_service).
def _token_to_tv_sym(token: str) -> Optional[str]:
    with token_to_tv_lock:
        return token_to_tv.get(str(token))

def on_tick(tick_data: dict):
    """Very lightweight; maintain compatibility. (feed_service will update shared structures directly.)"""
    try:
        token = tick_data.get("tk") or tick_data.get("token")
        tv_sym = tick_data.get("ts") or tick_data.get("symbol")
        lp = tick_data.get("lp") or tick_data.get("last_price") or tick_data.get("ltp")

        if token and not tv_sym:
            tv_sym = _token_to_tv_sym(token)

        if not tv_sym or lp is None:
            if logger.isEnabledFor(logging.DEBUG):
                logger.debug("Ignored tick (missing symbol/lp): %s", tick_data)
            return

        price = safe_decimal(lp)
        if price is None:
            logger.warning("Invalid lp in tick for %s: %s", tv_sym, lp)
            return

        with live_prices_lock:
            live_prices[tv_sym] = price
        with last_tick_lock:
            last_tick_time[tv_sym] = time.time()
        feed_last_global['value'] = time.time()

        if not ws_ready_event.is_set():
            ws_ready_event.set()
            logger.info("WebSocket readiness event set (first tick received)")

        threading.Thread(target=check_trailing_sl_and_reentry, args=(tv_sym, price), daemon=True).start()

    except Exception:
        logger.exception("Exception in on_tick callback: %s", tick_data)

# ---------------- FEED (DELEGATED TO feed_service) ----------------
# Import the feed_service module we created that runs the working feed loop
from feed_service import start_feed_thread as feedservice_start

def start_feed_thread():
    global feed_thread
    if feed_thread and feed_thread.is_alive():
        logger.info("Feed thread already running.")
        return feed_thread

    # Build shared references for feed_service so it updates the same structures used by main.
    shared = {
        'feed_tokens': feed_tokens,
        'feed_tokens_lock': feed_tokens_lock,
        'token_to_tv': token_to_tv,
        'token_to_tv_lock': token_to_tv_lock,
        'subscribed_set': subscribed_set,
        'subscribed_set_lock': subscribed_set_lock,
        'live_prices': live_prices,
        'live_prices_lock': live_prices_lock,
        'last_tick_time': last_tick_time,
        'last_tick_lock': last_tick_lock,
        'ws_ready_event': ws_ready_event,
        'feed_thread_stop': feed_thread_stop,
        'feed_last_global': feed_last_global,
        'check_trailing_sl_and_reentry': check_trailing_sl_and_reentry,  # pass function ref
        'TICK_STALE_SECONDS': TICK_STALE_SECONDS,
        'STABLE_WAIT': STABLE_WAIT,
        'MIN_RESTART_BACKOFF': MIN_RESTART_BACKOFF,
        'MAX_RESTART_BACKOFF': MAX_RESTART_BACKOFF
    }

    # choose a symbol to subscribe initially (you may leave this blank and subscribe later via webhook)
    initial_symbol = None
    with feed_tokens_lock:
        # if there is already a symbol subscribed, use it; otherwise leave to webhook to subscribe
        if subscribed_set:
            initial_symbol = next(iter(subscribed_set))[0]

    # if you want a default symbol, uncomment below:
    # initial_symbol = initial_symbol or "NIFTY04NOV25P26000"

    # Start the feed_service thread for the initial symbol if available; otherwise start service without subscription
    if initial_symbol:
        feed_thread = feedservice_start(api, initial_symbol, shared)
    else:
        # start a generic worker (it will still call start_websocket and allow later subscribe)
        feed_thread = feedservice_start(api, "NIFTY04NOV25P26000", shared)

    logger.info("Feed thread started (delegated to feed_service).")
    return feed_thread

def stop_feed_thread():
    logger.info("Stopping feed thread...")
    feed_thread_stop.set()
    try:
        if hasattr(api, "stop_websocket"):
            api.stop_websocket()
    except Exception:
        logger.debug("api.stop_websocket not available or failed.")

# ---------------- WATCHDOG (UNCHANGED) ----------------
def feed_watchdog(period: int = WATCHDOG_PERIOD, stale_threshold: float = FALLBACK_STALE_SECS):
    logger.info("Feed watchdog started (period=%s, stale_threshold=%s)", period, stale_threshold)
    while not feed_thread_stop.is_set():
        now = time.time()
        with last_tick_lock:
            items = list(last_tick_time.items())
        for tsym, ts in items:
            if now - ts > stale_threshold:
                logger.warning("No tick for %s in %.1fs — REST fallback", tsym, now - ts)
                with feed_tokens_lock:
                    token = feed_tokens.get(tsym)
                price = get_price_by_token(tsym, token)
                if price is not None:
                    with live_prices_lock:
                        live_prices[tsym] = price
                    with last_tick_lock:
                        last_tick_time[tsym] = now
                    threading.Thread(target=check_trailing_sl_and_reentry, args=(tsym, price), daemon=True).start()
        safe_sleep(period)

# ---------------- WEBHOOK & HEALTH (UNCHANGED) ----------------
@app.route("/health", methods=["GET"])
def health():
    status = {
        "feed_thread_alive": feed_thread is not None and feed_thread.is_alive(),
        "subscribed_count": len(subscribed_set),
        "last_tick_any": datetime.utcfromtimestamp(feed_last_global['value']).isoformat() if feed_last_global['value'] else None
    }
    return jsonify(status), 200

@app.route("/webhook", methods=["POST"])
def webhook_endpoint():
    # unchanged — it uses subscribe_token etc which still operate on the shared maps
    try:
        payload = request.get_json(force=True)
        if not payload:
            return jsonify({"status": "error", "reason": "empty payload"}), 400

        trading_symbol = payload.get("symbol") or payload.get("underlying") or payload.get("trading_symbol")
        tv_sym = tv_to_shoonya(trading_symbol)
        raw_side = payload.get("side")
        if tv_sym is None or raw_side is None:
            logger.warning("Invalid webhook payload: %s", payload)
            return jsonify({"status": "error", "reason": "missing symbol or side"}), 400

        side_norm = normalize_to_long_short(raw_side)
        qty = int(payload.get("qty") or get_qty_for_symbol(tv_sym) or 1)
        trailing_sl = safe_decimal(payload.get("trailing_sl")) or TRAILING_SL_DEFAULT
        reentry_buffer = safe_decimal(payload.get("reentry_buffer")) or Decimal("1")

        token = None
        with feed_tokens_lock:
            token = feed_tokens.get(tv_sym)

        if not token:
            try:
                res = api.searchscrip(exchange=DEFAULT_EXCHANGE, searchtext=tv_sym)
                if res and isinstance(res, dict) and res.get("values"):
                    token = res["values"][0].get("token")
            except Exception:
                logger.exception("searchscrip failed for %s", tv_sym)
            if token:
                with feed_tokens_lock:
                    feed_tokens[tv_sym] = token
                with token_to_tv_lock:
                    token_to_tv[str(token)] = tv_sym

        with feed_tokens_lock:
            for k in list(feed_tokens.keys()):
                if k != tv_sym:
                    prev_token = feed_tokens.pop(k, None)
                    if prev_token:
                        unsubscribe_token(prev_token)

        subscribed = subscribe_token(tv_sym, token)

        threading.Thread(
            target=_place_market_and_register_trade,
            args=(tv_sym, side_norm, qty, trailing_sl, reentry_buffer, token),
            daemon=True
        ).start()

        return jsonify({"status": "accepted", "symbol": tv_sym, "side": side_norm, "subscribed": subscribed}), 200
    except Exception:
        logger.exception("Error in webhook_endpoint")
        return jsonify({"status": "error", "reason": "internal error"}), 500

def _place_market_and_register_trade(tv_sym: str, side_norm: str, qty: int,
                                     trailing_sl: Decimal, reentry_buffer: Decimal, token: Optional[str]):
    # unchanged logic
    try:
        order_result = place_market_order(tv_sym, side_norm, qty)
        entry_price = None
        if order_result and order_result.get("avg_price"):
            entry_price = safe_decimal(order_result.get("avg_price"))
        if entry_price is None:
            with live_prices_lock:
                entry_price = live_prices.get(tv_sym)
        if entry_price is None:
            entry_price = get_price_by_token(tv_sym, token) or Decimal("0")

        with active_trades_lock:
            active_trades[tv_sym] = {
                "side": side_norm,
                "qty": qty,
                "entry_price": float(entry_price),
                "highest": float(entry_price) if side_norm == "LONG" else None,
                "lowest": float(entry_price) if side_norm == "SHORT" else None,
                "trailing_sl": float(trailing_sl),
                "reentry_buffer": float(reentry_buffer),
                "token": token,
                "created_at": time.time(),
                "last_update": time.time()
            }

        logger.info("Registered active trade %s side=%s entry=%s qty=%s", tv_sym, side_norm, entry_price, qty)
    except Exception:
        logger.exception("Error placing market order and registering trade for %s", tv_sym)

# ---------------- SIGNALS & SHUTDOWN ----------------
def _signal_handler(signum, frame):
    logger.info("Signal %s received — shutting down...", signum)
    try:
        stop_feed_thread()
        with subscribed_set_lock:
            tokens = [t for (_, t) in subscribed_set]
        for t in tokens:
            try:
                unsubscribe_token(t)
            except Exception:
                logger.debug("Error unsubscribing during shutdown: %s", t)
        safe_sleep(0.5)
    except Exception:
        logger.exception("Exception during shutdown")
    finally:
        logger.info("Shutdown complete. Exiting.")
        os._exit(0)

signal.signal(signal.SIGINT, _signal_handler)
signal.signal(signal.SIGTERM, _signal_handler)

# ---------------- MAIN ----------------
def main():
    global api, feed_thread
    logger.info("Initializing Shoonya API session for %s", USER)
    api = get_api()
    if api is None:
        logger.error("get_api() returned None. Ensure it returns an authenticated Shoonya API client.")
        return

    try:
        if hasattr(api, "login"):
            if PASSWORD is None or APPKEY is None:
                logger.warning("PASSWORD or APPKEY not set as env vars. Skipping login() call - ensure get_api() returned an authenticated client.")
            else:
                login_res = api.login(userid=USER, password=PASSWORD, vendor_code=VCODE,
                                      api_secret=APPKEY, imei=IMEI, token=TOKEN)
                if login_res and login_res.get("stat") == "Ok":
                    logger.info("Shoonya login successful for %s", USER)
                else:
                    logger.error("Shoonya login failed: %s", login_res)
                    return
        else:
            logger.info("API wrapper does not expose login(); assuming get_api() returned an authenticated session.")
    except Exception:
        logger.exception("Login exception")
        return

    # Start feed using feed_service (delegated)
    feed_thread = start_feed_thread()

    # Start watchdog unchanged
    threading.Thread(target=feed_watchdog, daemon=True).start()

    flask_port = int(os.environ.get("WEBHOOK_PORT", "8000"))
    logger.info("Starting webhook server on port %d", flask_port)
    app.run(host="0.0.0.0", port=flask_port, threaded=True)

# Run when executed directly
if __name__ == "__main__":
    main()
