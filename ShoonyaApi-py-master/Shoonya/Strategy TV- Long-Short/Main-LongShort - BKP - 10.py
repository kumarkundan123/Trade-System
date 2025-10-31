#!/usr/bin/env python3
"""
Main_LongShort_production.py

Single-session Shoonya WebSocket feed with:
 - dedicated feed thread (auto-restart + exponential backoff)
 - automatic re-subscribe after reconnect
 - REST fallback for stale tokens
 - webhook handler to place trades (placeholder order functions)
 - graceful shutdown and health endpoint

REQUIREMENTS:
 - api_client.get_api() must return an authenticated Shoonya/Noren API client instance
 - utils.tv_to_shoonya(trading_symbol) must convert incoming symbol to broker tradingsymbol
 - Run under a process manager in production (systemd / docker / k8s + Gunicorn for Flask)

NOTE: Replace placeholder order logic with your proven, tested order manager.
"""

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
import time

trade_lock = Lock()
last_trade_time = {}

# ---------------- CONFIGURATION ----------------
DEFAULT_EXCHANGE = os.environ.get("SHOONYA_DEFAULT_EXCHANGE", "NFO")
TRAILING_SL_DEFAULT = Decimal(os.environ.get("TRAILING_SL_DEFAULT", "12"))
STABLE_WAIT = float(os.environ.get("SHOONYA_STABLE_WAIT", "8.0"))
FALLBACK_STALE_SECS = float(os.environ.get("FALLBACK_STALE_SECS", "3.0"))
WATCHDOG_PERIOD = int(os.environ.get("WATCHDOG_PERIOD", "5"))
TICK_STALE_SECONDS = float(os.environ.get("TICK_STALE_SECONDS", "30.0"))  # if no tick this long, restart feed
MIN_RESTART_BACKOFF = float(os.environ.get("MIN_RESTART_BACKOFF", "1.0"))
MAX_RESTART_BACKOFF = float(os.environ.get("MAX_RESTART_BACKOFF", "60.0"))

# Credentials (use env vars in prod)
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

# Thread-safe maps and locks
feed_tokens: Dict[str, str] = {}         # tv_sym -> token
feed_tokens_lock = threading.RLock()

token_to_tv: Dict[str, str] = {}         # token -> tv_sym
token_to_tv_lock = threading.RLock()

subscribed_set: Set[Tuple[str, str]] = set()  # set of (tv_sym, token) to avoid duplicates
subscribed_set_lock = threading.RLock()

live_prices: Dict[str, Decimal] = {}
live_prices_lock = threading.RLock()

last_tick_time: Dict[str, float] = {}    # tv_sym -> last tick epoch seconds
last_tick_lock = threading.RLock()

active_trades: Dict[str, Dict[str, Any]] = {}
active_trades_lock = threading.RLock()

# Feed control
feed_thread: Optional[threading.Thread] = None
feed_thread_stop = threading.Event()
feed_last_global_tick: Optional[float] = None  # last tick across any symbol
ws_ready_event = threading.Event()

# Flask app
app = Flask(__name__)

# ---------------- HELPERS ----------------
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
    if s in ("LONG", "BUY", "B"):
        return "LONG"
    return "SHORT"

def get_qty_for_symbol(tv_sym: str) -> int:
    return int(os.environ.get("DEFAULT_QTY", "75"))

def can_trade(symbol, cooldown=3):
    """Prevent duplicate orders within `cooldown` seconds."""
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
    except Exception as e:
        logger.error("Position check failed for %s: %s", symbol, e)
        return False

# ---------------- PRICE FETCHERS ----------------
def get_ltp(tradingsymbol: str, exchange: str = DEFAULT_EXCHANGE) -> Optional[Decimal]:
    try:
        with feed_tokens_lock:
            token = feed_tokens.get(tradingsymbol)
        if token:
            try:
                res = api.get_quotes(exchange, token)
            except TypeError:
                res = api.get_quotes(token)
            if res:
                if isinstance(res, dict) and res.get("lp"):
                    return safe_decimal(res["lp"])
                if isinstance(res, list) and len(res) > 0 and "lp" in res[0]:
                    return safe_decimal(res[0]["lp"])
        # fallback to searchscrip
        try:
            res = api.searchscrip(exchange=exchange, searchtext=tradingsymbol)
            if res and isinstance(res, dict) and res.get("values"):
                token = res["values"][0].get("token")
                if token:
                    with feed_tokens_lock:
                        feed_tokens[tradingsymbol] = token
                    q = api.get_quotes(exchange, token)
                    if q and isinstance(q, dict) and q.get("lp"):
                        return safe_decimal(q["lp"])
        except Exception:
            logger.debug("searchscrip/get_quotes fallback failed for %s", tradingsymbol)
        logger.warning("LTP not found for %s", tradingsymbol)
        return None
    except Exception:
        logger.exception("get_ltp failed for %s", tradingsymbol)
        return None

def get_price_by_token(tv_sym: str, token: Optional[str], exchange: str = DEFAULT_EXCHANGE) -> Optional[Decimal]:
    try:
        if token:
            try:
                q = api.get_quotes(token)
            except TypeError:
                try:
                    q = api.get_quotes(exchange, token)
                except TypeError:
                    q = None
            if q:
                if isinstance(q, dict) and "lp" in q:
                    return safe_decimal(q.get("lp"))
                if isinstance(q, list) and len(q) > 0 and isinstance(q[0], dict) and "lp" in q[0]:
                    return safe_decimal(q[0].get("lp"))
        return get_ltp(tv_sym, exchange=exchange)
    except Exception:
        logger.exception("get_price_by_token failed for %s (token=%s)", tv_sym, token)
        return None

# ---------------- ORDER PLACEHOLDERS ----------------
# Replace with your production-grade order manager (idempotency, tracking, retries)
def place_market_order(tv_sym: str, side: str, qty: int) -> dict:
    try:
        bs = "B" if side.upper() == "LONG" else "S"
        order = api.place_order(
            buy_or_sell=bs,
            product_type="M",
            exchange=DEFAULT_EXCHANGE,
            tradingsymbol=tv_sym,
            quantity=qty,
            discloseqty=0,
            price_type="MKT",
            retention="DAY",
            remarks="AutoOrder",
        )
        if order and order.get("stat") == "Ok":
            logger.info("Market order placed: %s %s qty=%s", bs, tv_sym, qty)
        else:
            logger.error("Market order failed: %s", order)
        return order or {}
    except Exception:
        logger.exception("Error placing market order for %s", tv_sym)
        return {}

def place_sl_order(tv_sym: str, side: str, qty: int, price: Decimal) -> dict:
    try:
        bs = "S" if side.upper() == "LONG" else "B"
        order = api.place_order(
            buy_or_sell=bs,
            product_type="M",
            exchange=DEFAULT_EXCHANGE,
            tradingsymbol=tv_sym,
            quantity=qty,
            discloseqty=0,
            price_type="MKT",
            trigger_price=str(price),
            retention="DAY",
            remarks="AutoSL",
        )
        if order and order.get("stat") == "Ok":
            logger.info("SL order placed: %s at %s", tv_sym, price)
        else:
            logger.error("SL order failed: %s", order)
        return order or {}
    except Exception:
        logger.exception("Error placing SL order for %s", tv_sym)
        return {}

def place_reentry_order(tv_sym: str, side: str, qty: int) -> dict:
    try:
        bs = "B" if side.upper() == "LONG" else "S"
        order = api.place_order(
            buy_or_sell=bs,
            product_type="M",
            exchange=DEFAULT_EXCHANGE,
            tradingsymbol=tv_sym,
            quantity=qty,
            discloseqty=0,
            price_type="MKT",
            retention="DAY",
            remarks="ReEntry",
        )
        if order and order.get("stat") == "Ok":
            logger.info("Reentry order placed: %s %s qty=%s", bs, tv_sym, qty)
        else:
            logger.error("Reentry order failed: %s", order)
        return order or {}
    except Exception:
        logger.exception("Error placing reentry order for %s", tv_sym)
        return {}

# ---------------- TRAILING SL LOGIC (unchanged) ----------------
def check_trailing_sl_and_reentry(tv_sym: str, price: Decimal):
    try:
        if not is_position_open(tv_sym, side):
            logger.info("Manual square-off detected for %s, skipping SL/re-entry", tv_sym)
            # remove from active_trades dict if you keep one
            active_trades.pop(tv_sym, None)
            return

        with active_trades_lock:
            trade = active_trades.get(tv_sym)
            if not trade:
                return

            side = trade.get("side")
            qty = trade.get("qty", get_qty_for_symbol(tv_sym))
            entry_price = safe_decimal(trade.get("entry_price"))
            trailing_sl = safe_decimal(trade.get("trailing_sl", TRAILING_SL_DEFAULT))
            highest = safe_decimal(trade.get("highest"))
            lowest = safe_decimal(trade.get("lowest"))

            if entry_price is None:
                entry_price = price
                trade["entry_price"] = float(entry_price)

            if side == "LONG":
                if highest is None or price > highest:
                    trade["highest"] = float(price)
                    highest = price
                sl_price = None
                if highest is not None:
                    sl_price = highest - trailing_sl
                if sl_price is not None and price <= sl_price:
                    logger.info("Trailing SL hit (LONG) for %s: price=%s sl=%s", tv_sym, price, sl_price)
                    threading.Thread(target=_handle_sl_hit, args=(tv_sym, trade, price), daemon=True).start()
                    return
            else:
                if lowest is None or price < lowest:
                    trade["lowest"] = float(price)
                    lowest = price
                sl_price = None
                if lowest is not None:
                    sl_price = lowest + trailing_sl
                if sl_price is not None and price >= sl_price:
                    logger.info("Trailing SL hit (SHORT) for %s: price=%s sl=%s", tv_sym, price, sl_price)
                    threading.Thread(target=_handle_sl_hit, args=(tv_sym, trade, price), daemon=True).start()
                    return

            trade["last_update"] = time.time()
    except Exception:
        logger.exception("Error in check_trailing_sl_and_reentry for %s", tv_sym)

def sync_active_trades():
    positions = api.get_positions()
    open_symbols = {p['tradingsymbol'] for p in positions if float(p['netqty']) != 0}
    for sym in list(active_trades.keys()):
        if sym not in open_symbols:
            logger.info("Cleaning stale active trade: %s (manually closed)", sym)
            active_trades.pop(sym, None)

def _handle_sl_hit(tv_sym: str, trade: Dict[str, Any], hit_price: Decimal):
    try:
        if not is_position_open(tv_sym, side):
            logger.info("Manual square-off detected for %s, skipping SL/re-entry", tv_sym)
            # remove from active_trades dict if you keep one
            active_trades.pop(tv_sym, None)
            return

        side = trade.get("side")
        qty = trade.get("qty", get_qty_for_symbol(tv_sym))
        if side == "LONG":
            place_sl_order(tv_sym, "SELL", qty, hit_price)
        else:
            place_sl_order(tv_sym, "BUY", qty, hit_price)

        with active_trades_lock:
            closed = active_trades.pop(tv_sym, None)

        if closed:
            logger.info("Trade closed for %s, reentry placeholder executed", tv_sym)
    except Exception:
        logger.exception("Error handling SL hit for %s", tv_sym)

# ---------------- SUBSCRIBE / UNSUBSCRIBE ----------------
def _register_feed_token(tv_sym: str, token: str):
    with feed_tokens_lock, token_to_tv_lock, subscribed_set_lock:
        feed_tokens[tv_sym] = token
        token_to_tv[str(token)] = tv_sym
        subscribed_set.add((tv_sym, str(token)))

def _unregister_feed_token_by_token(token: str):
    with feed_tokens_lock, token_to_tv_lock, subscribed_set_lock:
        tv = token_to_tv.pop(str(token), None)
        if tv:
            feed_tokens.pop(tv, None)
        # remove from subscribed_set
        subscribed_set_copy = set(s for s in subscribed_set if s[1] != str(token))
        subscribed_set.clear()
        subscribed_set.update(subscribed_set_copy)

def subscribe_token(tv_sym: str, token: Optional[str]) -> bool:
    if not token:
        logger.warning("subscribe_token: No token for %s", tv_sym)
        return False
    key = (tv_sym, str(token))
    try:
        with subscribed_set_lock:
            if key in subscribed_set:
                logger.debug("subscribe_token: already subscribed %s -> %s", tv_sym, token)
                _register_feed_token(tv_sym, token)  # ensure mapping present
                return True
        sub_str = f"{DEFAULT_EXCHANGE}|{token}"
        api.subscribe(sub_str)
        _register_feed_token(tv_sym, token)
        logger.info("Subscribed: %s -> %s", tv_sym, token)
        return True
    except Exception:
        logger.exception("Failed to subscribe %s (token=%s)", tv_sym, token)
        return False

def unsubscribe_token(token: Optional[str]) -> bool:
    if not token:
        logger.warning("unsubscribe_token: No token provided.")
        return False
    try:
        unsub_str = f"{DEFAULT_EXCHANGE}|{token}"
        api.unsubscribe(unsub_str)
        _unregister_feed_token_by_token(token)
        logger.info("Unsubscribed token: %s", token)
        return True
    except Exception:
        logger.exception("Failed to unsubscribe token %s", token)
        return False

# ---------------- WEBSOCKET CALLBACKS ----------------
def _token_to_tv_sym(token: str) -> Optional[str]:
    with token_to_tv_lock:
        return token_to_tv.get(str(token))

def on_tick(tick_data: dict):
    """Very lightweight; avoid blocking. Offload heavy tasks to threads."""
    try:
        global feed_last_global_tick
        token = tick_data.get("tk") or tick_data.get("token")
        # some payloads may have 'ts' or 'symbol' as tradingsymbol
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
        feed_last_global_tick = time.time()

        if not ws_ready_event.is_set():
            ws_ready_event.set()
            logger.info("WebSocket readiness event set (first tick received)")

        # offload heavy logic
        threading.Thread(target=check_trailing_sl_and_reentry, args=(tv_sym, price), daemon=True).start()

    except Exception:
        logger.exception("Exception in on_tick callback: %s", tick_data)

def on_error_cb(error: Any):
    logger.warning("WebSocket error callback: %s", error)
    # fallback: try to populate via REST for all known tokens
    with feed_tokens_lock:
        items = list(feed_tokens.items())
    for tv_sym, token in items:
        price = get_price_by_token(tv_sym, token)
        if price is not None:
            with live_prices_lock:
                live_prices[tv_sym] = price
            with last_tick_lock:
                last_tick_time[tv_sym] = time.time()
            threading.Thread(target=check_trailing_sl_and_reentry, args=(tv_sym, price), daemon=True).start()

# ---------------- FEED WORKER (auto-restart + resubscribe) ----------------
def _resubscribe_all():
    with subscribed_set_lock:
        to_resub = list(subscribed_set)
    if not to_resub:
        logger.debug("No tokens to resubscribe.")
        return
    logger.info("Re-subscribing %d tokens after reconnect...", len(to_resub))
    for tv_sym, token in to_resub:
        try:
            api.subscribe(f"{DEFAULT_EXCHANGE}|{token}")
            logger.debug("Re-subscribed %s -> %s", tv_sym, token)
        except Exception:
            logger.exception("Failed to re-subscribe %s -> %s", tv_sym, token)

def start_live_feed():
    # Start WebSocket first
    api.start_websocket(order_update_callback=None, subscribe_callback=on_tick)
    time.sleep(2)  # Allow connection to stabilize

# Wait until feed_stop or stale detection
    feed_last_global_tick = None
    start_wait = time.time()
    # Wait STABLE_WAIT seconds for first tick
    got = ws_ready_event.wait(timeout=5)
    if not got:
        logger.warning("WebSocket did not produce first tick within %.1fs.", 5)

    # Search for instrument token
    res = api.searchscrip(exchange='NFO', searchtext='NIFTY04NOV25P26000')
    if not res or "values" not in res:
        logger.error("Failed to fetch token for %s", 'NIFTY04NOV25P26000')
        return

    token = res["values"][0]["token"]
    SYMBOL = 'NIFTY04NOV25P26000'
    logger.info(f"Subscribing to {SYMBOL} | Token: {token}")
    # token = 47676
    # Subscribe properly
    api.subscribe(f"{DEFAULT_EXCHANGE}|{token}")

    # Keep the process alive to continue receiving ticks
    while True:
        time.sleep(1)
def _feed_worker():
    """Persistent worker: start websocket, monitor ticks, restart if stale using backoff."""
    backoff = MIN_RESTART_BACKOFF
    global feed_last_global_tick
    logger.info("Feed worker started.")
    while not feed_thread_stop.is_set():
        try:
            ws_ready_event.clear()
            logger.info("Calling api.start_websocket() (subscribe_callback=on_tick)")
            api.start_websocket(order_update_callback=None, subscribe_callback=on_tick)
            time.sleep(2)  # Allow connection to stabilize

            # immediately re-subscribe known tokens (many wrappers accept subscribe anytime)
            _resubscribe_all()

            # Wait until feed_stop or stale detection
            feed_last_global_tick = None
            start_wait = time.time()
            # Wait STABLE_WAIT seconds for first tick
            got = ws_ready_event.wait(timeout=STABLE_WAIT)
            if not got:
                logger.warning("WebSocket did not produce first tick within %.1fs.", STABLE_WAIT)

            # Monitor ticks and restart if stale
            while not feed_thread_stop.is_set():
                now = time.time()
                last_tick = feed_last_global_tick or 0
                idle = now - last_tick if last_tick else None
                if idle is not None and idle > TICK_STALE_SECONDS:
                    logger.warning("No ticks for %.1fs (>%s) — restarting websocket.", idle, TICK_STALE_SECONDS)
                    try:
                        # try to stop websocket if available
                        if hasattr(api, "stop_websocket"):
                            api.stop_websocket()
                    except Exception:
                        logger.debug("api.stop_websocket not available or failed.")
                    break  # break to outer restart loop
                # sleep a short interval
                safe_sleep(1.0)
            # if we reached here, attempt reconnect after a backoff
             # Keep the process alive to continue receiving ticks
            while True:
                time.sleep(1)

        except Exception:
            logger.exception("Feed worker caught exception while running websocket.")
        # backoff before restart
        if feed_thread_stop.is_set():
            break
        logger.info("Feed worker sleeping for %.1fs before restart (backoff).", backoff)
        safe_sleep(backoff)
        backoff = min(backoff * 2, MAX_RESTART_BACKOFF)
    logger.info("Feed worker exiting cleanly.")

def start_feed_thread():
    global feed_thread
    if feed_thread and feed_thread.is_alive():
        logger.info("Feed thread already running.")
        return
    feed_thread_stop.clear()
    feed_thread = threading.Thread(target=_feed_worker, daemon=True)
    feed_thread.start()
    logger.info("Feed thread started.")

def stop_feed_thread():
    logger.info("Stopping feed thread...")
    feed_thread_stop.set()
    try:
        if hasattr(api, "stop_websocket"):
            api.stop_websocket()
    except Exception:
        logger.debug("api.stop_websocket not available or failed.")

# ---------------- WATCHDOG (REST fallback for stale tokens) ----------------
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

# ---------------- WEBHOOK & HEALTH ENDPOINT ----------------
@app.route("/health", methods=["GET"])
def health():
    status = {
        "feed_thread_alive": feed_thread is not None and feed_thread.is_alive(),
        "subscribed_count": len(subscribed_set),
        "last_tick_any": datetime.utcfromtimestamp(feed_last_global_tick).isoformat() if feed_last_global_tick else None
    }
    return jsonify(status), 200

@app.route("/webhook", methods=["POST"])
def webhook_endpoint():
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

        # Resolve token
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

        # Single-active-trade mode: unsubscribe others
        with feed_tokens_lock:
            for k in list(feed_tokens.keys()):
                if k != tv_sym:
                    prev_token = feed_tokens.pop(k, None)
                    if prev_token:
                        unsubscribe_token(prev_token)

        # Subscribe this token
        subscribed = subscribe_token(tv_sym, token)

        # Place order & register trade asynchronously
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
        # unsubscribe all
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
    global api
    logger.info("Initializing Shoonya API session for %s", USER)
    api = get_api()
    if api is None:
        logger.error("get_api() returned None. Ensure it returns an authenticated Shoonya API client.")
        return

    # Login if api exposes login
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

    # Start feed thread & watchdog
    start_feed_thread()
    threading.Thread(target=feed_watchdog, daemon=True).start()

    # Start Flask (for demo; in production run under proper WSGI)
    flask_port = int(os.environ.get("WEBHOOK_PORT", "8000"))
    logger.info("Starting webhook server on port %d", flask_port)
    app.run(host="0.0.0.0", port=flask_port, threaded=True)
import threading
import time
import logging

# Example logger setup
# logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(message)s")
# logger = logging.getLogger("TradeSync")

# Mock objects (replace with your real ones)
api = None           # your API object (e.g., Angel, Shoonya, etc.)
active_trades = {}   # dict of current live trades

# --- Your sync function ---
def sync_active_trades():
    try:
        positions = api.get_positions()
        open_symbols = {p['tradingsymbol'] for p in positions if float(p['netqty']) != 0}
        for sym in list(active_trades.keys()):
            if sym not in open_symbols:
                logger.info("Cleaning stale active trade: %s (manually closed)", sym)
                active_trades.pop(sym, None)
    except Exception as e:
        logger.error("Error in sync_active_trades: %s", e)

# --- Timer-based Scheduler Class ---
class TradeSyncScheduler:
    def __init__(self, interval_sec=10):
        self.interval = interval_sec
        self._timer = None
        self._running = False

    def _run(self):
        """Internal loop to call sync_active_trades periodically."""
        if not self._running:
            return
        sync_active_trades()  # Run your function
        self._schedule_next()  # Reschedule

    def _schedule_next(self):
        """Schedules the next timer run."""
        self._timer = threading.Timer(self.interval, self._run)
        self._timer.daemon = True  # Won’t block program exit
        self._timer.start()

    def start(self):
        """Start the scheduler."""
        if not self._running:
            logger.info("Starting TradeSyncScheduler (every %s seconds)...", self.interval)
            self._running = True
            self._schedule_next()

    def stop(self):
        """Stop the scheduler."""
        if self._running:
            self._running = False
            if self._timer:
                self._timer.cancel()
            logger.info("TradeSyncScheduler stopped.")

# --- Example usage ---
if __name__ == "__main__":
    
    main()
    # Start periodic trade sync
    scheduler = TradeSyncScheduler(interval_sec=10)
    scheduler.start()
    
    # Keep app alive (or run inside Flask/websocket loop)
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        scheduler.stop()