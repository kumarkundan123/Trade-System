#!/usr/bin/env python3
"""
Production-ready Shoonya trading bot with WebSocket feed support and Reentry Logic.
Enhanced version with trailing stop loss and intelligent reentry system.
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
from datetime import datetime, timedelta

# Shoonya API client import (assume correct package is installed)
from api_client import get_api
from utils import parse_payload, tv_to_shoonya
# ------------------ SMALL HELPERS & LOCKS ------------------
import threading
from decimal import Decimal
import time


import threading
import time
from decimal import Decimal

# Feed & state
feed_tokens = {}                # tv_sym -> feed token (populated by webhook/token lookup)
feed_tokens_lock = threading.RLock()

live_prices = {}                # tradingsymbol -> Decimal price (updated by on_tick or fallback)
live_prices_lock = threading.RLock()

last_tick_time = {}             # tradingsymbol -> timestamp of last tick
last_tick_lock = threading.RLock()

active_trades = {}              # your existing structure (trade info per tradingsymbol)
active_trades_lock = threading.RLock()

# Websocket control
ws_feed_stop_event = threading.Event()
ws_ready_event = threading.Event()   # set on first tick after start

# Tuneable
STABLE_WAIT = 8.0   # seconds to wait for first tick after websocket start
FALLBACK_STALE_SECS = 30.0  # if no tick for this many seconds, fetch via REST


def normalize_to_long_short(side: str) -> str:
    """Return 'LONG' for BUY/B/LONG variants, otherwise 'SHORT'."""
    s = (str(side) if side is not None else "").strip().upper()
    return "LONG" if s in ("BUY", "B", "LONG") else "SHORT"

# Thread-safety primitives for shared structures
active_trades_lock = threading.RLock()
feed_tokens_lock = threading.RLock()
live_prices_lock = threading.RLock()
last_tick_lock = threading.RLock()
# (near other global state)
ws_ready_event = threading.Event()  # set when first tick arrives after a start

# Maintain last tick times to detect stale feeds
last_tick_time: dict = {}


getcontext().prec = 12

# ------------------ CONFIG ------------------
DEBUG_MODE = True
DEBUG_LOG_FILE = None

# Trailing Stop Loss Configuration
TRAILING_SL_POINTS = Decimal("2")

# Reentry Configuration
REENTRY_BUFFER_POINTS = Decimal("3")  # Buffer points for reentry trigger
MAX_REENTRY_ATTEMPTS = 3  # Maximum reentry attempts per symbol per day
REENTRY_PRECISION = Decimal("2")  # Precision for reentry trigger
MAX_CONSECUTIVE_LOSSES = 3  # Maximum consecutive losses before stopping
TRADING_SESSION_MINUTES = 375  # Trading session duration (6.25 hours default)
INTRADAY_HIGH_LOW_RESET = True  # Reset high/low daily (configurable for future)

# Polling and Timing
POLL_INTERVAL_SECONDS = 2
HEARTBEAT_INTERVAL = 300
ORDER_POLL_INTERVAL = 1.0
ORDER_FILL_TIMEOUT = 30

# Order Defaults
DEFAULT_PRODUCT_TYPE = "M"
DEFAULT_EXCHANGE = "NFO"
DEFAULT_DISCLOSEQTY = 0
DEFAULT_QTY = 75
DEFAULT_TRIGGER_PRICE = None
DEFAULT_RETENTION = "DAY"
DEFAULT_REMARKS = 'webhook_order'

# API Configuration
WEBHOOK_SECRET = 'https://d67141bd9a47.ngrok-free.app/webhook'
USER = 'FN100750'
PASSWORD = 'Adib$1985'
VCODE = 'FN100750_U'
APPKEY = '69cfd90bfff4fa135af8f2e7df2d1d6d'
IMEI = 'abc1234'
TOKEN = 'ZI5ZAX3S7352XNT7Y4775BI5SP57V32J'

RETRY_MAX = 3
RETRY_BACKOFF_BASE = 1.5

class WebSocketState:
    def __init__(self):
        self.connected = False
        self.authenticated = False

ws_state = WebSocketState()

def on_open(ws):
    ws_state.connected = True
    ws_state.authenticated = False
    # ... rest of your code

def on_close(ws, close_status_code, close_msg):
    ws_state.connected = False
    ws_state.authenticated = False
    # ... rest of your code
def on_error(ws, error):
    logger.error("WebSocket error: %s", error)
    ws_state.connected = False
    ws_state.authenticated = False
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

# Reentry tracking per symbol
symbol_reentry_data: Dict[str, Dict[str, Any]] = {}
reentry_data_lock = threading.RLock()

api_lock = threading.Lock()
shutdown_event = threading.Event()

# WebSocket feed state
ws_feed_thread = None
ws_feed_stop_event = threading.Event()
feed_tokens: Dict[str, str] = {}  # map TV symbol -> Shoonya token
live_prices: Dict[str, Decimal] = {}  # symbol -> current price
live_prices_lock = threading.RLock()

# Trading session tracking
trading_session_start = None
trading_session_end = None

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

def is_trading_session_active() -> bool:
    """Check if current time is within trading session"""
    if not trading_session_start or not trading_session_end:
        return True  # Default to active if not configured
    
    current_time = datetime.now()
    return trading_session_start <= current_time <= trading_session_end

def initialize_trading_session():
    """Initialize trading session times"""
    global trading_session_start, trading_session_end
    now = datetime.now()
    trading_session_start = now.replace(hour=9, minute=15, second=0, microsecond=0)
    trading_session_end = trading_session_start + timedelta(minutes=TRADING_SESSION_MINUTES)
    logger.info("Trading session: %s to %s", trading_session_start, trading_session_end)

def get_or_create_reentry_data(symbol: str) -> Dict[str, Any]:
    """Get or create reentry tracking data for a symbol"""
    with reentry_data_lock:
        if symbol not in symbol_reentry_data:
            symbol_reentry_data[symbol] = {
                "previous_high": None,
                "previous_low": None,
                "daily_reentry_count": 0,
                "consecutive_losses": 0,
                "last_reset_date": datetime.now().date(),
                "reentry_enabled": True,
                "last_stop_hit_time": None,
                "total_trades_today": 0
            }
        
        # Reset daily counters if new day
        data = symbol_reentry_data[symbol]
        current_date = datetime.now().date()
        if data["last_reset_date"] != current_date:
            data["daily_reentry_count"] = 0
            data["consecutive_losses"] = 0
            data["last_reset_date"] = current_date
            data["total_trades_today"] = 0
            if INTRADAY_HIGH_LOW_RESET:
                data["previous_high"] = None
                data["previous_low"] = None
            logger.info("Reset daily counters for %s", symbol)
        
        return data
def cleanup_old_prices():
    """Clean up old price data to prevent memory leaks"""
    with live_prices_lock:
        # Keep only prices for symbols we're actively monitoring
        active_symbols = set()
        
        with active_trades_lock:
            active_symbols.update(active_trades.keys())
        
        with reentry_data_lock:
            active_symbols.update(symbol_reentry_data.keys())
        
        # Remove prices for symbols we're not monitoring
        symbols_to_remove = set(live_prices.keys()) - active_symbols
        for sym in symbols_to_remove:
            del live_prices[sym]
        
        if symbols_to_remove:
            logger.debug("Cleaned up prices for %d inactive symbols", len(symbols_to_remove))



# ------------------ API LOGIN ------------------
def ensure_login() -> bool:
    with api_lock:
        try:
            # First check if we're already logged in
            if getattr(api, "logged_in", False):
                # Validate session with a lightweight call
                try:
                    test = api.get_limits()
                    if test and test.get("stat") == "Ok":
                        return True
                    else:
                        logger.warning("Session validation failed, re-logging in")
                        api.logged_in = False
                except Exception:
                    logger.warning("Session validation exception, re-logging in")
                    api.logged_in = False
            
            # Perform login
            logger.info("Performing login")
            resp = api.login(userid=USER, password=PASSWORD, vendor_code=VCODE,
                             api_secret=APPKEY, imei=IMEI, token=TOKEN)
            if not resp or resp.get("stat") != "Ok":
                logger.error("Login failed: %s", resp)
                return False
            
            # Validate login worked
            test = api.get_limits()
            if not test or test.get("stat") != "Ok":
                logger.error("Login verification failed: %s", test)
                return False
            
            api.logged_in = True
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
                
            # The response is a list of order status updates
            if not isinstance(resp, list) or len(resp) == 0:
                safe_sleep(1.0)
                continue
            
            # Get the most recent status (first item in the list)
            latest_status = resp[0]
            
            # Extract filled quantity - try multiple field names
            filled_qty = 0
            for field in ["fillshares", "filled_qty", "flqty"]:
                if field in latest_status and latest_status[field]:
                    try:
                        filled_qty = int(float(latest_status[field]))
                        break
                    except (ValueError, TypeError):
                        continue
            
            # Extract average price - try multiple field names
            avg = None
            for field in ["avgprc", "avg_price", "flprc"]:
                if field in latest_status and latest_status[field]:
                    try:
                        avg_val = float(latest_status[field])
                        if avg_val > 0:  # Only use positive prices
                            avg = avg_val
                            break
                    except (ValueError, TypeError):
                        continue
            
            if avg:
                avg_price = Decimal(str(avg))
            
            filled_total = filled_qty
            last_seen = latest_status
            
            # Check order status
            status = latest_status.get("status", "").upper()
            
            logger.debug("Order %s status: %s, filled: %d/%d, avg_price: %s", 
                        order_id, status, filled_qty, expected_qty, avg_price)
            
            # Order is complete if status is COMPLETE or filled quantity matches expected
            if status == "COMPLETE" or filled_qty >= expected_qty:
                logger.info("Order %s filled: qty=%d, avg_price=%s", order_id, filled_qty, avg_price)
                return {"filled_qty": filled_qty, "avg_price": avg_price, "raw": latest_status}
            
            # If order is rejected or cancelled
            if status in ["REJECTED", "CANCELLED", "CANCELED"]:
                logger.error("Order %s failed with status: %s", order_id, status)
                return {"filled_qty": filled_qty, "avg_price": avg_price, "raw": latest_status}
                
        except Exception as e:
            logger.exception("poll_order_until_filled exception for order %s: %s", order_id, e)
        
        safe_sleep(1.0)

    # Timeout reached
    if last_seen:
        logger.warning("Order %s polling timeout - last status: %s, filled: %d/%d", 
                      order_id, last_seen.get("status"), filled_total, expected_qty)
        return {"filled_qty": filled_total, "avg_price": avg_price, "raw": last_seen}
    
    logger.error("Order %s polling failed - no response received", order_id)
    return None

def get_price_by_token(tv_sym: str, token: str):
    """Return numeric LTP or None. Prefer token-based get_quotes; fallback to get_ltp(tv_sym)."""
    try:
        if token:
            try:
                q = api.get_quotes(token)  # wrapper may accept just token
            except TypeError:
                q = api.get_quotes(DEFAULT_EXCHANGE, token)  # or (exchange, token)
            # adapt to wrapper's response shape
            if q is None:
                api_price = None
            elif isinstance(q, dict) and "lp" in q:
                api_price = q.get("lp")
            elif isinstance(q, list) and q and isinstance(q[0], dict) and "lp" in q[0]:
                api_price = q[0].get("lp")
            else:
                api_price = None
            if api_price is not None:
                return Decimal(str(api_price))
        # token failed or missing -> fallback to get_ltp (your existing helper)
        lp = get_ltp(tv_sym, exchange=DEFAULT_EXCHANGE)
        if lp is not None:
            return Decimal(str(lp))
    except Exception:
        logger.exception("get_price_by_token failed for %s (token=%s)", tv_sym, token)
    return None
def on_tick(tick_data):
    """
    Called by Shoonya API for every subscribed tick.
    Keep minimal: update live_prices/time and spawn non-blocking SL/re-entry worker.
    """
    try:
        tsym = tick_data.get("ts") or tick_data.get("symbol")
        lp = tick_data.get("lp")
        if not tsym or lp is None:
            if logger.isEnabledFor(logging.DEBUG):
                logger.debug("Ignored tick: %s", tick_data)
            return

        try:
            price = Decimal(str(lp))
        except (TypeError, ValueError) as e:
            logger.warning("Invalid lp for %s: %s (%s)", tsym, lp, e)
            return

        with live_prices_lock:
            live_prices[tsym] = price
        with last_tick_lock:
            last_tick_time[tsym] = time.time()

        # signal readiness (first tick after a start)
        if not ws_ready_event.is_set():
            ws_ready_event.set()
            logger.info("WebSocket readiness event set (first tick received)")

        # Spawn background check so tick handler returns quickly
        threading.Thread(target=check_trailing_sl_and_reentry, args=(tsym, price), daemon=True).start()

    except Exception:
        logger.exception("Exception in on_tick: %s", tick_data)
def on_error(err):
    """Called when websocket reports an error — fallback to REST for active token(s)."""
    logger.warning("WebSocket error: %s — invoking REST fallback", err)
    # snapshot tokens
    with feed_tokens_lock:
        items = list(feed_tokens.items())
    for tv_sym, token in items:
        price = get_price_by_token(tv_sym, token)
        if price is not None:
            with live_prices_lock:
                live_prices[tv_sym] = price
            with last_tick_lock:
                last_tick_time[tv_sym] = time.time()
            # dispatch same async SL/reentry check
            threading.Thread(target=check_trailing_sl_and_reentry, args=(tv_sym, price), daemon=True).start()
def subscribe_token(tv_sym: str, token: str):
    try:
        if not token:
            logger.warning("subscribe_token: no token for %s", tv_sym)
            return False
        try:
            api.subscribe(token)
        except TypeError:
            api.subscribe(DEFAULT_EXCHANGE, token)
        logger.info("Subscribed %s -> %s", tv_sym, token)
        return True
    except Exception:
        logger.exception("Failed to subscribe %s", tv_sym)
        return False

def unsubscribe_token(token: str):
    try:
        if not token:
            return
        # some wrappers support unsubscribe(token) or unsubscribe(exchange, token)
        try:
            api.unsubscribe(token)
        except TypeError:
            api.unsubscribe(DEFAULT_EXCHANGE, token)
        logger.info("Unsubscribed token %s", token)
    except Exception:
        logger.exception("Failed to unsubscribe token %s", token)
def handle_tradingview_webhook(payload: dict):
    """
    payload must include: 'symbol' (trading symbol string) and 'side' ('BUY'/'SELL' etc)
    This function will:
      - resolve token (searchscrip or cached)
      - unsubscribe previous token if any
      - subscribe new token
      - place initial market order (uses existing place_market_order)
    """
    try:
        tv_sym = payload.get("symbol") or payload.get("trading_symbol")
        raw_side = payload.get("side")
        if not tv_sym or not raw_side:
            logger.warning("Invalid webhook payload: %s", payload)
            return

        side_norm = normalize_to_long_short(raw_side)  # LONG / SHORT

        # lookup or fetch token for tv_sym (use your existing method)
        token = None
        # If you already cache feed_tokens, check it first
        with feed_tokens_lock:
            token = feed_tokens.get(tv_sym)

        if not token:
            # use your existing searchscrip or token fetcher:
            try:
                res = api.searchscrip(exchange=DEFAULT_EXCHANGE, stext=tv_sym)
                # adapt to wrapper result; example below expects res["values"][0]["token"]
                token = res["values"][0]["token"] if res and res.get("values") else None
            except Exception:
                logger.exception("Token lookup failed for %s", tv_sym)
            if token:
                with feed_tokens_lock:
                    feed_tokens[tv_sym] = token

        # Unsubscribe existing (single-signal system: assume only one active symbol at a time)
        # If you allow multiple in future, change logic to manage set of active tokens.
        prev_token = None
        prev_sym = None
        with feed_tokens_lock:
            # find any previously subscribed tv_sym that's not this one
            for k in list(feed_tokens.keys()):
                if k != tv_sym:
                    prev_sym = k
                    prev_token = feed_tokens.pop(k, None)
                    break

        if prev_token:
            unsubscribe_token(prev_token)

        # Subscribe new token
        subscribed = subscribe_token(tv_sym, token)

        # place initial market order asynchronously (so webhook response is immediate)
        # Use your existing order function names. Here's a placeholder call:
        threading.Thread(target=place_market_and_register_trade, args=(tv_sym, side_norm, token), daemon=True).start()

    except Exception:
        logger.exception("Error handling webhook payload: %s", payload)
def place_market_and_register_trade(tv_sym: str, side_norm: str, token: str):
    """
    Place initial market order, register trade in active_trades with essential fields:
    qty, side (LONG/SHORT), entry_price, highest/lowest, trailing_sl, etc.
    This uses your existing order placement functions; adapt below as needed.
    """
    try:
        # Determine quantity from your config or payload; placeholder 'qty' below
        qty = get_qty_for_symbol(tv_sym)  # implement or reuse existing logic

        # place market order (use your existing implementation)
        # Example: order_result = place_market_order(tv_sym, side_norm, qty)
        order_result = place_market_order(tv_sym, side_norm, qty)

        # decide entry price: if order_result returns price use it; else read live_prices
        entry_price = None
        if order_result and order_result.get("avg_price"):
            entry_price = Decimal(str(order_result["avg_price"]))
        else:
            with live_prices_lock:
                entry_price = live_prices.get(tv_sym)

        if entry_price is None:
            # fallback to REST for immediate entry price
            entry_price = get_price_by_token(tv_sym, token)

        # register active trade
        with active_trades_lock:
            active_trades[tv_sym] = {
                "side": side_norm,
                "qty": qty,
                "entry_price": entry_price,
                "highest": entry_price if side_norm == "LONG" else None,
                "lowest": entry_price if side_norm == "SHORT" else None,
                "trailing_sl": Decimal("12"),  # default; read from config/payload if provided
                "token": token,
                "last_update": time.time(),
                # add other fields your system needs
            }

        logger.info("Placed market order and registered trade for %s side=%s entry=%s", tv_sym, side_norm, entry_price)

    except Exception:
        logger.exception("Error placing market order for %s %s", tv_sym, side_norm)
def check_trailing_sl_and_reentry(tv_sym: str, price: Decimal):
    """
    1) Update highest/lowest since entry
    2) Check trailing SL distance; if hit, place SL order
    3) If SL hit and reentry conditions satisfied, place reentry
    """
    try:
        with active_trades_lock:
            trade = active_trades.get(tv_sym)
            if not trade:
                return  # no active trade for this symbol

            side = trade["side"]
            trailing_sl = Decimal(trade.get("trailing_sl", "12"))
            entry = trade.get("entry_price")

            # update highest/lowest
            if side == "LONG":
                prev_high = trade.get("highest") or entry
                if price > prev_high:
                    trade["highest"] = price
                # trailing SL price = highest - trailing_sl
                sl_price = trade["highest"] - trailing_sl
                # if price <= sl_price -> SL hit
                if price <= sl_price:
                    logger.info("Trailing SL hit for %s: price %s <= sl %s", tv_sym, price, sl_price)
                    # place SL order (use your existing function)
                    threading.Thread(target=place_sl_and_maybe_reentry, args=(tv_sym, trade, price), daemon=True).start()
                    # remove or mark trade closed depending on your flow
                    return

            else:  # SHORT
                prev_low = trade.get("lowest") or entry
                if price < prev_low:
                    trade["lowest"] = price
                # trailing SL price = lowest + trailing_sl
                sl_price = trade["lowest"] + trailing_sl
                if price >= sl_price:
                    logger.info("Trailing SL hit for %s (SHORT): price %s >= sl %s", tv_sym, price, sl_price)
                    threading.Thread(target=place_sl_and_maybe_reentry, args=(tv_sym, trade, price), daemon=True).start()
                    return

            # update last_update timestamp
            trade["last_update"] = time.time()

    except Exception:
        logger.exception("Error in check_trailing_sl_and_reentry for %s with price %s", tv_sym, price)
def place_sl_and_maybe_reentry(tv_sym: str, trade: dict, hit_price: Decimal):
    try:
        # Place SL order using your existing API functions
        side = trade["side"]
        qty = trade["qty"]
        # decide sell/buy depending on side
        if side == "LONG":
            # sell to close
            place_sl_order(tv_sym, "SELL", qty, hit_price)
        else:
            place_sl_order(tv_sym, "BUY", qty, hit_price)

        # Mark trade closed or update state as per your logic
        with active_trades_lock:
            # You may want to keep record for reentry
            closed_trade = active_trades.pop(tv_sym, None)

        # Re-entry logic — example: if price retraces back above highest + buffer => reentry
        # Implement your exact reentry rules; placeholder below:
        if closed_trade:
            reentry_buffer = Decimal("1.0")  # configurable
            if closed_trade["side"] == "LONG":
                # wait for price to cross above previous highest + buffer
                # Use get_price_by_token in a loop with small sleeps, or depend on on_tick to call check again
                pass  # keep your original reentry implementation
    except Exception:
        logger.exception("Error placing SL/reentry for %s", tv_sym)
def start_global_ws():
    # ensure we don't start twice
    if ws_ready_event.is_set() or (not ws_feed_stop_event.is_set() and any(last_tick_time)):
        logger.info("WebSocket already running or started")
    try:
        api.start_websocket(order_update_callback=None, subscribe_callback=on_tick)
        logger.info("Started global Shoonya WebSocket (subscribe_callback=on_tick)")
    except Exception:
        logger.exception("Failed to start global websocket")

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
                # Mark trade as failed if it exists
                tradingsymbol = params.get("tradingsymbol")
                if tradingsymbol:
                    with active_trades_lock:
                        t = active_trades.get(tradingsymbol)
                        if t and t.get("status") == "PENDING":
                            t["status"] = "FAILED"
                            t["error"] = f"Order placement failed: {resp}"
                            logger.error("Trade %s marked as FAILED", tradingsymbol)
                order_queue.task_done()
                continue
            
            order_id = None
            if isinstance(resp, dict):
                data = resp.get("data") or resp
                order_id = data.get("norenordno") or data.get("orderid") or data.get("orderno") or data.get("order_id")
            
            tradingsymbol = params.get("tradingsymbol")
            logger.info("Order accepted: tradingsymbol=%s order_id=%s", tradingsymbol, order_id)
            
            # Update trade with order details
            if tradingsymbol and order_id:
                with active_trades_lock:
                    t = active_trades.get(tradingsymbol)
                    if t:
                        t["pending_order_id"] = order_id
                        t["pending_order_params"] = params
                        t["order_submitted_at"] = time.time()
                        t["status"] = "SUBMITTED"
                        logger.info("Trade %s status updated to SUBMITTED", tradingsymbol)
                
                # Poll for fill
                fill_info = poll_order_until_filled(order_id, expected_qty=int(params.get("quantity", 0)))
                
                # Process fill results with proper locking
                with active_trades_lock:
                    t = active_trades.get(tradingsymbol)
                    if not t:
                        logger.error("Trade disappeared during fill processing: %s", tradingsymbol)
                        order_queue.task_done()
                        continue
                        
                    if fill_info:
                        filled_qty = int(fill_info.get("filled_qty", 0))
                        avg_price = decimal_or_none(fill_info.get("avg_price"))
                        
                        if avg_price and filled_qty > 0:
                            # Properly activate the trade
                            t["entry_price"] = avg_price
                            t["qty"] = filled_qty
                            t["last_known_price"] = avg_price
                            t["peak_price"] = avg_price  # Initialize peak price
                            t["status"] = "ACTIVE"
                            t["filled_via_order"] = True
                            
                            # Set initial stop price ONCE
                            if t["side"] == "LONG":
                                t["stop_price"] = (avg_price - TRAILING_SL_POINTS).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                            else:
                                t["stop_price"] = (avg_price + TRAILING_SL_POINTS).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                            
                            logger.info("Trade %s ACTIVATED: qty=%s avg_price=%.4f stop=%.4f peak=%.4f",
                                        tradingsymbol, filled_qty, avg_price, t["stop_price"], t["peak_price"])
                        else:
                            t["status"] = "FILL_ERROR"
                            logger.error("Trade %s fill processing failed: avg_price=%s filled_qty=%s", 
                                        tradingsymbol, avg_price, filled_qty)
                    else:
                        t["status"] = "PARTIAL_FILL"
                        logger.warning("Trade %s marked as PARTIAL_FILL", tradingsymbol)
                
                # Update reentry data OUTSIDE the active_trades_lock to avoid deadlock
                if fill_info and filled_qty > 0 and avg_price:
                    reentry_data = get_or_create_reentry_data(tradingsymbol)
                    
                    # Get trade data again with lock for reentry updates
                    with active_trades_lock:
                        t = active_trades.get(tradingsymbol)
                        if t and t.get("status") == "ACTIVE":
                            # Update reentry tracking data
                            if t["side"] == "LONG":
                                if reentry_data["previous_high"] is None or avg_price > reentry_data["previous_high"]:
                                    reentry_data["previous_high"] = avg_price
                                    logger.debug("Updated previous_high for %s: %.2f", tradingsymbol, avg_price)
                            else:  # SHORT
                                if reentry_data["previous_low"] is None or avg_price < reentry_data["previous_low"]:
                                    reentry_data["previous_low"] = avg_price
                                    logger.debug("Updated previous_low for %s: %.2f", tradingsymbol, avg_price)
                            
                            reentry_data["total_trades_today"] += 1
                            logger.info("Reentry data updated for %s: total_trades=%d", 
                                       tradingsymbol, reentry_data["total_trades_today"])
            
            order_queue.task_done()
            
        except Exception:
            logger.exception("Order worker loop exception")
            # Make sure to mark task as done even on exception
            try:
                order_queue.task_done()
            except:
                pass


# ------------------ REENTRY LOGIC ------------------
def check_reentry_conditions(symbol: str, current_price: Decimal) -> Optional[str]:
    """Check if reentry conditions are met. Returns 'BUY' or 'SELL' if reentry should trigger."""
    
    if not is_trading_session_active():
        return None
    
    reentry_data = get_or_create_reentry_data(symbol)
    
    # Check if reentry is enabled for this symbol
    if not reentry_data["reentry_enabled"]:
        return None
    
    # Check consecutive losses limit
    if reentry_data["consecutive_losses"] >= MAX_CONSECUTIVE_LOSSES:
        logger.debug("Reentry disabled for %s: consecutive losses (%d) >= limit (%d)", 
                    symbol, reentry_data["consecutive_losses"], MAX_CONSECUTIVE_LOSSES)
        return None
    
    # Check daily reentry attempts
    if reentry_data["daily_reentry_count"] >= MAX_REENTRY_ATTEMPTS:
        logger.debug("Reentry disabled for %s: daily attempts (%d) >= limit (%d)", 
                    symbol, reentry_data["daily_reentry_count"], MAX_REENTRY_ATTEMPTS)
        return None
    
    # Check for LONG reentry (price crosses above previous high + buffer)
    if (reentry_data["previous_high"] is not None and 
        current_price >= (reentry_data["previous_high"] + REENTRY_BUFFER_POINTS + REENTRY_PRECISION)):
        logger.info("LONG reentry condition met for %s: price=%.2f, prev_high=%.2f, trigger=%.2f", 
                   symbol, current_price, reentry_data["previous_high"], 
                   reentry_data["previous_high"] + REENTRY_BUFFER_POINTS + REENTRY_PRECISION)
        return "BUY"
    
    # Check for SHORT reentry (price crosses below previous low - buffer)
    if (reentry_data["previous_low"] is not None and 
        current_price <= (reentry_data["previous_low"] - REENTRY_BUFFER_POINTS - REENTRY_PRECISION)):
        logger.info("SHORT reentry condition met for %s: price=%.2f, prev_low=%.2f, trigger=%.2f", 
                   symbol, current_price, reentry_data["previous_low"], 
                   reentry_data["previous_low"] - REENTRY_BUFFER_POINTS - REENTRY_PRECISION)
        return "SELL"
    
    return None

def execute_reentry_trade(symbol: str, side: str, current_price: Decimal):
    """Execute a reentry trade"""
    try:
        # Check if there's already an active trade (with proper locking)
        with active_trades_lock:
            existing_trade = active_trades.get(symbol)
            if existing_trade and existing_trade.get("status") in ["PENDING", "SUBMITTED", "ACTIVE"]:
                logger.warning("Reentry blocked for %s - existing active trade", symbol)
                return
            
            # Create new trade record immediately to prevent duplicates
            params = build_order_params(symbol, side, DEFAULT_QTY, tag="REENTRY")
            
            active_trades[symbol] = {
                "side": "LONG" if str(side).strip().upper() in ("BUY", "B", "LONG") else "SHORT",
                "qty": DEFAULT_QTY,
                "entry_price": None,
                "status": "PENDING",
                "pending_order_params": params,
                "created_at": time.time(),
                "is_reentry": True,
                "reentry_trigger_price": current_price
            }
            
            logger.info("REENTRY trade created for %s: side=%s qty=%s trigger_price=%.2f", 
                       symbol, side, DEFAULT_QTY, current_price)
        
        # Update reentry counters
        reentry_data = get_or_create_reentry_data(symbol)
        reentry_data["daily_reentry_count"] += 1
        
        # Enqueue order
        enqueue_order(params)
        
        logger.info("REENTRY order enqueued for %s: attempts=%d", 
                   symbol, reentry_data["daily_reentry_count"])
        
    except Exception:
        logger.exception("Error executing reentry trade for %s", symbol)
        # Clean up failed trade record
        with active_trades_lock:
            if symbol in active_trades and active_trades[symbol].get("status") == "PENDING":
                del active_trades[symbol]
                logger.error("Cleaned up failed reentry trade record for %s", symbol)


# ------------------ TRAILING STOP MONITOR ------------------
token_cache = {}

def get_ltp(tradingsymbol: str, exchange: str = "NFO") -> Optional[Decimal]:
    """Fallback LTP fetcher when WebSocket data is not available"""
    try:
        token = token_cache.get(tradingsymbol)
        if not token:
            scrip = api.searchscrip(exchange=exchange, searchtext=tradingsymbol)
            if not scrip or "values" not in scrip or len(scrip["values"]) == 0:
                return None
            token = scrip["values"][0]["token"]
            token_cache[tradingsymbol] = token
        
        quote = api.get_quotes(exchange, token)
        
        # Check if response is valid and successful
        if not quote or quote.get("stat") != "Ok":
            return None
            
        # Get lp directly from root level (not from quote["data"])
        lp = quote.get("lp")
        return Decimal(str(lp)) if lp is not None else None
        
    except Exception:
        logger.exception("Failed to fetch LTP for %s", tradingsymbol)
        return None



def get_current_price(tradingsymbol: str) -> Optional[Decimal]:
    """Get current price from WebSocket feed first, fallback to API"""
    print(f"Requesting price for: {tradingsymbol}")
    
    # Try WebSocket feed first
    with live_prices_lock:
        if tradingsymbol in live_prices:
            price = live_prices[tradingsymbol]
            print(f"Found in WebSocket feed: {price}")
            return price
        else:
            print(f"Symbol not found in live_prices. Available symbols: {list(live_prices.keys())}")
    
    # Fallback to API
    print("Falling back to API...")
    api_price = get_ltp(tradingsymbol, exchange="NFO")
    print(f"API returned: {api_price}")
    return api_price


def update_high_low_for_symbol(symbol: str, price: Decimal):
    """Update previous high/low for a symbol"""
    reentry_data = get_or_create_reentry_data(symbol)
    
    # Update previous high
    if reentry_data["previous_high"] is None or price > reentry_data["previous_high"]:
        reentry_data["previous_high"] = price
        logger.debug("Updated previous high for %s: %.2f", symbol, price)
    
    # Update previous low
    if reentry_data["previous_low"] is None or price < reentry_data["previous_low"]:
        reentry_data["previous_low"] = price
        logger.debug("Updated previous low for %s: %.2f", symbol, price)

def handle_stop_loss_hit(symbol: str, trade: Dict[str, Any], stop_price: Decimal):
    """Handle stop loss hit and update reentry data"""
    reentry_data = get_or_create_reentry_data(symbol)
    
    # Update consecutive losses
    reentry_data["consecutive_losses"] += 1
    reentry_data["last_stop_hit_time"] = time.time()
    
    # Update high/low based on the peak price reached
    peak_price = trade.get("peak_price")
    if peak_price:
        if trade["side"] == "LONG":
            if reentry_data["previous_high"] is None or peak_price > reentry_data["previous_high"]:
                reentry_data["previous_high"] = peak_price
        else:  # SHORT
            if reentry_data["previous_low"] is None or peak_price < reentry_data["previous_low"]:
                reentry_data["previous_low"] = peak_price
    
    logger.info("Stop loss hit for %s: consecutive_losses=%d, prev_high=%.2f, prev_low=%.2f", 
               symbol, reentry_data["consecutive_losses"], 
               reentry_data["previous_high"] or 0, reentry_data["previous_low"] or 0)

def monitor_trailing_sl():
    logger.info("Trailing stop monitor started")
    
    while not shutdown_event.is_set():
        try:
            # Get all symbols that need monitoring (active trades + reentry candidates)
            symbols_to_monitor = set()
            
            with active_trades_lock:
                for sym, t in list(active_trades.items()):
                    if t.get("status") == "ACTIVE" and "entry_price" in t:
                        symbols_to_monitor.add(sym)
            
            # Add symbols with reentry potential
            with reentry_data_lock:
                for sym, data in symbol_reentry_data.items():
                    if (data["reentry_enabled"] and 
                        data["consecutive_losses"] < MAX_CONSECUTIVE_LOSSES and
                        data["daily_reentry_count"] < MAX_REENTRY_ATTEMPTS and
                        (data["previous_high"] is not None or data["previous_low"] is not None)):
                        symbols_to_monitor.add(sym)
            
            # Monitor each symbol
            for sym in symbols_to_monitor:
                try:
                    current_price = get_current_price(sym)
                    if current_price is None:
                        logger.debug("TRAILING DEBUG %s: current_price is None, skipping", sym)
                        continue
                    
                    # Ensure current_price is Decimal for consistent comparison
                    current_price = Decimal(str(current_price))
                    logger.debug("TRAILING DEBUG %s: Got current price %.2f", sym, float(current_price))
                    
                    # Update high/low tracking
                    update_high_low_for_symbol(sym, current_price)
                    
                    # Check active trades for trailing stop
                    with active_trades_lock:
                        t = active_trades.get(sym)
                        if t and t.get("status") == "ACTIVE" and "entry_price" in t:
                            logger.debug("TRAILING DEBUG %s: Found active trade", sym)
                            t["last_known_price"] = current_price
                            
                            side = t.get("side")
                            current_stop_price = t.get("stop_price")
                            peak_price = t.get("peak_price")
                            
                            # Log raw values before conversion
                            logger.info("TRAILING RAW DATA %s: side=%s, current_stop=%s, peak=%s", 
                                       sym, side, current_stop_price, peak_price)
                            
                            # Convert all prices to Decimal for consistent comparison
                            if current_stop_price is not None:
                                current_stop_price = Decimal(str(current_stop_price))
                            if peak_price is not None:
                                peak_price = Decimal(str(peak_price))
                            
                            if not all([side, current_stop_price, peak_price]):
                                logger.warning("Missing trade data for %s: side=%s, stop=%s, peak=%s", 
                                             sym, side, current_stop_price, peak_price)
                                continue
                            
                            # Comprehensive debug logging
                            logger.info("=== TRAILING STOP DEBUG START %s ===", sym)
                            logger.info("TRAILING DATA %s: side=%s, current=%.2f, peak=%.2f, stop=%.2f", 
                                       sym, side, float(current_price), float(peak_price), float(current_stop_price))
                            
                            # Log data types
                            logger.info("TRAILING TYPES %s: current_price=%s, peak_price=%s, stop_price=%s", 
                                       sym, type(current_price), type(peak_price), type(current_stop_price))
                            
                            # Handle both possible side formats: "LONG"/"SHORT" and "B"/"S"
                            is_long_position = side in ["LONG", "B", "BUY"]
                            is_short_position = side in ["SHORT", "S", "SELL"]
                            
                            logger.info("TRAILING POSITION TYPE %s: is_long=%s, is_short=%s", 
                                       sym, is_long_position, is_short_position)
                            
                            # Update trailing stop INSIDE the lock
                            if is_long_position:
                                condition_met = current_price > peak_price
                                logger.info("LONG CONDITION CHECK %s: current > peak = %.2f > %.2f = %s", 
                                           sym, float(current_price), float(peak_price), condition_met)
                                
                                if condition_met:
                                    old_peak = float(peak_price)
                                    old_stop = float(current_stop_price)
                                    t["peak_price"] = current_price
                                    new_stop = (current_price - TRAILING_SL_POINTS).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                                    t["stop_price"] = new_stop
                                    logger.info("LONG %s: TRAILING STOP UPDATED - peak: %.2f->%.2f, stop: %.2f->%.2f", 
                                               sym, old_peak, float(current_price), old_stop, float(new_stop))
                                else:
                                    logger.info("LONG %s: NO TRAILING STOP UPDATE NEEDED", sym)
                                    
                            elif is_short_position:
                                condition_met = current_price < peak_price
                                logger.info("SHORT CONDITION CHECK %s: current < peak = %.2f < %.2f = %s", 
                                           sym, float(current_price), float(peak_price), condition_met)
                                
                                if condition_met:
                                    old_peak = float(peak_price)
                                    old_stop = float(current_stop_price)
                                    t["peak_price"] = current_price
                                    new_stop = (current_price + TRAILING_SL_POINTS).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                                    t["stop_price"] = new_stop
                                    logger.info("SHORT %s: TRAILING STOP UPDATED - peak: %.2f->%.2f, stop: %.2f->%.2f", 
                                               sym, old_peak, float(current_price), old_stop, float(new_stop))
                                else:
                                    logger.info("SHORT %s: NO TRAILING STOP UPDATE NEEDED", sym)
                            else:
                                logger.warning("UNKNOWN POSITION TYPE %s: side=%s", sym, side)

                            # Get the updated stop price for hit check
                            final_stop_price = t.get("stop_price")
                            if final_stop_price is not None:
                                final_stop_price = Decimal(str(final_stop_price))

                            # Check for stop hit INSIDE the lock
                            if is_long_position:
                                stop_hit = current_price <= final_stop_price
                                logger.info("LONG STOP HIT CHECK %s: current <= stop = %.2f <= %.2f = %s", 
                                           sym, float(current_price), float(final_stop_price), stop_hit)
                                
                                if stop_hit:
                                    logger.info("LONG Stop hit for %s at %.2f (stop: %.2f)", sym, float(current_price), float(final_stop_price))
                                    params = build_order_params(sym, "SELL", t.get("qty", 0), tag="STOP")
                                    enqueue_order(params)
                                    t["status"] = "STOP_HIT"
                                    t["stop_hit_at"] = time.time()
                                    t["stop_hit_price"] = current_price
                                    # Handle stop loss hit outside the lock to avoid deadlock
                                    threading.Thread(target=handle_stop_loss_hit, args=(sym, t.copy(), final_stop_price), daemon=True).start()
                                
                            elif is_short_position:
                                stop_hit = current_price >= final_stop_price
                                logger.info("SHORT STOP HIT CHECK %s: current >= stop = %.2f >= %.2f = %s", 
                                           sym, float(current_price), float(final_stop_price), stop_hit)
                                
                                if stop_hit:
                                    logger.info("SHORT Stop hit for %s at %.2f (stop: %.2f)", sym, float(current_price), float(final_stop_price))
                                    params = build_order_params(sym, "BUY", t.get("qty", 0), tag="STOP")
                                    enqueue_order(params)
                                    t["status"] = "STOP_HIT"
                                    t["stop_hit_at"] = time.time()
                                    t["stop_hit_price"] = current_price
                                    # Handle stop loss hit outside the lock to avoid deadlock
                                    threading.Thread(target=handle_stop_loss_hit, args=(sym, t.copy(), final_stop_price), daemon=True).start()
                            
                            logger.info("=== TRAILING STOP DEBUG END %s ===", sym)
                        else:
                            logger.debug("TRAILING DEBUG %s: No active trade found or missing entry_price", sym)
                    
                    # Check for reentry conditions (only if no active trade)
                    with active_trades_lock:
                        active_trade = active_trades.get(sym)
                        if not active_trade or active_trade.get("status") not in ["PENDING", "SUBMITTED", "ACTIVE"]:
                            reentry_side = check_reentry_conditions(sym, current_price)
                            if reentry_side:
                                # Execute reentry outside the lock to avoid deadlock
                                threading.Thread(target=execute_reentry_trade, args=(sym, reentry_side, current_price), daemon=True).start()
                
                except Exception as e:
                    logger.exception("Error monitoring symbol %s: %s", sym, str(e))
            
            if symbols_to_monitor:
                logger.debug("Monitoring %d symbols: %s", len(symbols_to_monitor), list(symbols_to_monitor))
            
            # Cleanup when no symbols to monitor
            if len(symbols_to_monitor) == 0:
                cleanup_old_prices()
                
        except Exception as e:
            logger.exception("Trailing SL monitor exception: %s", str(e))
        
        safe_sleep(POLL_INTERVAL_SECONDS)

# ------------------ WEBSOCKET FEED ------------------
import websocket

# ------------------ WEBSOCKET FEED (Shoonya API) ------------------
# ------------------ WEBSOCKET FEED (Shoonya API) - conservative improved ------------------
def ws_feed_worker_old(symbols: list):
    """
    Uses api.start_websocket(order_update_callback=None, subscribe_callback=on_tick).
    Subscribes only after WS thread remains alive for a short stable window.
    When WS is dead or subscribe fails, proactively populate live_prices via get_ltp() fallback.
    """

    def on_tick(tick_data):
        try:
            tsym = tick_data.get("ts") or tick_data.get("symbol")
            lp = tick_data.get("lp")
            if not tsym or lp is None:
                if logger.isEnabledFor(logging.DEBUG):
                    logger.debug("Ignored tick (no ts/lp): %s", tick_data)
                return
            try:
                price = Decimal(str(lp))
            except (ValueError, TypeError) as e:
                logger.warning("Invalid price in tick for %s: %s (%s)", tsym, lp, e)
                return

            with live_prices_lock:
                live_prices[tsym] = price
            with last_tick_lock:
                last_tick_time[tsym] = time.time()

            # Mark websocket as ready (first tick received after start)
            if not ws_ready_event.is_set():
                ws_ready_event.set()
                logger.info("WebSocket readiness event set (first tick received)")

            logger.info("FEED UPDATE: %s = %.2f", tsym, price)

        except Exception:
            logger.exception("Exception in on_tick: %s", tick_data)

    def fallback_populate_from_api(token_items):
        """
        If websocket not available, call REST for each token and fill live_prices.
        Prefer token-based get_quotes if token is present to avoid SearchScrip misses.
        """
        for tv_sym, token in token_items:
            if ws_feed_stop_event.is_set():
                break
            if not token:
                logger.debug("No feed token for %s during fallback", tv_sym)
                # optionally try text-based search as a last resort
                try:
                    api_price = get_ltp(tv_sym, exchange=DEFAULT_EXCHANGE)
                except Exception:
                    api_price = None
            else:
                # Prefer direct quote by token to avoid SearchScrip "No Data"
                api_price = None
                try:
                    # Try common get_quotes signatures, be forgiving of API wrapper variants
                    try:
                        # some wrappers expect api.get_quotes(token)
                        q = api.get_quotes(token)
                    except TypeError:
                        # some wrappers expect api.get_quotes(exchange, token)
                        q = api.get_quotes(DEFAULT_EXCHANGE, token)
                    # q may be a dict or list; adapt as per your wrapper:
                    # If q contains 'lp' directly:
                    if q is None:
                        api_price = None
                    elif isinstance(q, dict) and "lp" in q:
                        api_price = q.get("lp")
                    elif isinstance(q, list) and len(q) > 0 and isinstance(q[0], dict) and "lp" in q[0]:
                        api_price = q[0].get("lp")
                    else:
                        # fallback to text-based search if token-based quote doesn't yield
                        api_price = None
                except Exception:
                    logger.exception("Token-based get_quotes failed for %s (token=%s)", tv_sym, token)
                    api_price = None

                # If token-based didn't give price, try your existing get_ltp tv_sym path
                if api_price is None:
                    try:
                        api_price = get_ltp(tv_sym, exchange=DEFAULT_EXCHANGE)
                    except Exception:
                        api_price = None

            if api_price is not None:
                try:
                    with live_prices_lock:
                        live_prices[tv_sym] = Decimal(str(api_price))
                    with last_tick_lock:
                        last_tick_time[tv_sym] = time.time()
                    logger.info("Fallback (API) populated price for %s = %s", tv_sym, api_price)
                except Exception:
                    logger.exception("Error storing fallback price for %s: %s", tv_sym, api_price)
            else:
                logger.debug("No price returned by fallback for %s", tv_sym)

            safe_sleep(0.05)

def ws_feed_worker(symbols: list):
    """
    Shoonya websocket worker with readiness check and robust REST fallback.
    Replaces older thread-liveness checks with an event that on_tick() sets
    when the first tick arrives. Subscribes only after the feed proves alive.
    """

    def on_tick(tick_data):
        """Called by Shoonya API for each incoming tick. Updates live_prices and last_tick_time,
        and sets ws_ready_event on the first tick after a start."""
        try:
            tsym = tick_data.get("ts") or tick_data.get("symbol")
            lp = tick_data.get("lp")
            if not tsym or lp is None:
                if logger.isEnabledFor(logging.DEBUG):
                    logger.debug("Ignored tick (no ts/lp): %s", tick_data)
                return

            try:
                price = Decimal(str(lp))
            except (ValueError, TypeError) as e:
                logger.warning("Invalid price in tick for %s: %s (%s)", tsym, lp, e)
                return

            with live_prices_lock:
                live_prices[tsym] = price
            with last_tick_lock:
                last_tick_time[tsym] = time.time()

            # Mark websocket as ready (first tick observed)
            if not ws_ready_event.is_set():
                ws_ready_event.set()
                logger.info("WebSocket readiness event set (first tick received)")

            logger.info("FEED UPDATE: %s = %.2f", tsym, price)

        except Exception:
            logger.exception("Exception in on_tick: %s", tick_data)

    def fallback_populate_from_api(token_items):
        """Populate live_prices using REST. Prefer token-based get_quotes when token present,
        otherwise fall back to get_ltp(tv_sym)."""
        for tv_sym, token in token_items:
            if ws_feed_stop_event.is_set():
                break
            if not token:
                logger.debug("No feed token for %s during fallback; trying symbolic get_ltp", tv_sym)
                try:
                    api_price = get_ltp(tv_sym, exchange=DEFAULT_EXCHANGE)
                except Exception:
                    api_price = None
            else:
                api_price = None
                # Try token-based get_quotes first (multiple wrapper signatures handled)
                try:
                    try:
                        q = api.get_quotes(token)
                    except TypeError:
                        q = api.get_quotes(DEFAULT_EXCHANGE, token)
                    if q is None:
                        api_price = None
                    elif isinstance(q, dict) and "lp" in q:
                        api_price = q.get("lp")
                    elif isinstance(q, list) and q and isinstance(q[0], dict) and "lp" in q[0]:
                        api_price = q[0].get("lp")
                    else:
                        api_price = None
                except Exception:
                    logger.exception("Token-based get_quotes failed for %s (token=%s)", tv_sym, token)
                    api_price = None

                # If no price via token-based call, try symbolic get_ltp
                if api_price is None:
                    try:
                        api_price = get_ltp(tv_sym, exchange=DEFAULT_EXCHANGE)
                    except Exception:
                        api_price = None

            if api_price is not None:
                try:
                    with live_prices_lock:
                        live_prices[tv_sym] = Decimal(str(api_price))
                    with last_tick_lock:
                        last_tick_time[tv_sym] = time.time()
                    logger.info("Fallback (API) populated price for %s = %s", tv_sym, api_price)
                except Exception:
                    logger.exception("Error storing fallback price for %s: %s", tv_sym, api_price)
            else:
                logger.debug("No price returned by fallback for %s", tv_sym)

            safe_sleep(0.05)

    retry_count = 0
    max_retries = 5

    while not ws_feed_stop_event.is_set() and retry_count < max_retries:
        try:
            logger.info("Starting Shoonya WebSocket (attempt %d/%d)", retry_count + 1, max_retries)

            # Clear readiness event before each new start
            ws_ready_event.clear()

            # Start the Shoonya websocket (wrapper handles internal threads)
            try:
                api.start_websocket(order_update_callback=None, subscribe_callback=on_tick)
                logger.info("Shoonya WebSocket start called successfully.")
            except Exception:
                logger.exception("Error calling api.start_websocket()")
                retry_count += 1
                # Backoff will occur in finally section; continue loop now
                continue

            # Wait for the first tick to confirm the feed is live
            STABLE_WAIT = 8.0  # seconds — tune if you need quicker or slower confirmation
            logger.debug("Waiting up to %.1fs for first tick to mark websocket ready", STABLE_WAIT)
            got_ready = ws_ready_event.wait(timeout=STABLE_WAIT)

            # Snapshot tokens under lock
            with feed_tokens_lock:
                token_items = list(feed_tokens.items())

            if got_ready:
                logger.info("WebSocket produced first tick — confirmed live feed.")
                if token_items:
                    logger.info("Attempting to subscribe to %d tokens", len(token_items))
                for tv_sym, token in token_items:
                    if ws_feed_stop_event.is_set():
                        break
                    if not token:
                        logger.warning("Missing token for %s, skipping subscribe", tv_sym)
                        continue
                    try:
                        try:
                            api.subscribe(token)
                            logger.info("Subscribed via api.subscribe(token): %s -> %s", tv_sym, token)
                        except TypeError:
                            try:
                                api.subscribe(DEFAULT_EXCHANGE, token)
                                logger.info("Subscribed via api.subscribe(exchange, token): %s -> %s", tv_sym, token)
                            except Exception:
                                try:
                                    api.subscribe(f"{DEFAULT_EXCHANGE}|{token}")
                                    logger.info("Subscribed via api.subscribe('EX|token'): %s -> %s", tv_sym, token)
                                except Exception as e:
                                    logger.error("Subscribe fallback failed for %s: %s", tv_sym, e)
                                    # populate fallback price if subscribe fails
                                    try:
                                        api_price = get_ltp(tv_sym, exchange=DEFAULT_EXCHANGE)
                                        if api_price is not None:
                                            with live_prices_lock:
                                                live_prices[tv_sym] = Decimal(str(api_price))
                                            with last_tick_lock:
                                                last_tick_time[tv_sym] = time.time()
                                            logger.info("Fallback (API) populated price for %s after subscribe failed", tv_sym)
                                    except Exception:
                                        logger.exception("Fallback after subscribe failed for %s", tv_sym)
                                    continue
                        safe_sleep(0.05)
                    except Exception:
                        logger.exception("Error subscribing to %s (%s)", tv_sym, token)
            else:
                logger.warning("No tick received within %.1fs — websocket may not be stable", STABLE_WAIT)
                if token_items:
                    logger.info("REST fallback population for %d tokens due to unstable WS", len(token_items))
                    fallback_populate_from_api(token_items)
                retry_count += 1
                # Let retry/backoff handle reconnect
                continue

            # Main run-loop: block until stop event or websocket stops delivering ticks
            while not ws_feed_stop_event.is_set():
                # If no recent ticks for all tokens, we may want to fall back proactively:
                # But here we only check whether ws_ready_event has been cleared externally
                # and whether the websocket remains producing ticks (watchdog thread handles staleness).
                safe_sleep(1.0)

            # If a stop was requested, attempt graceful close
            if ws_feed_stop_event.is_set():
                try:
                    if hasattr(api, "close_websocket"):
                        api.close_websocket()
                        logger.info("Requested Shoonya websocket close")
                except Exception:
                    logger.exception("Error while closing Shoonya websocket")

            # exit worker if stop requested
            if ws_feed_stop_event.is_set():
                logger.info("ws_feed_stop_event set - exiting websocket worker")
                return

        except Exception:
            logger.exception("WebSocket worker exception on attempt %d/%d", retry_count + 1, max_retries)
        finally:
            retry_count += 1
            if retry_count < max_retries and not ws_feed_stop_event.is_set():
                backoff_time = min(30, 5.0 * (2 ** (retry_count - 1)))
                logger.info("Waiting %.1f seconds before retry...", backoff_time)
                safe_sleep(backoff_time)

    logger.error("WebSocket worker stopped after %d attempts", retry_count)


def start_ws_feed(symbol_list):
    global ws_feed_thread
    if ws_feed_thread and ws_feed_thread.is_alive():
        logger.info("WS feed thread already running")
        return
    ws_feed_stop_event.clear()
    ws_feed_thread = threading.Thread(target=ws_feed_worker, args=(symbol_list,), daemon=True)
    ws_feed_thread.start()
    logger.info("WebSocket feed thread started (Shoonya API mode)")

# ------------------ WEBHOOK ------------------
@app.route("/webhook", methods=["POST"])
def webhook_handler():
    try:
        payload = parse_payload(request.get_json(force=True))
        tv_symbol = payload.get("underlying")
        side = payload.get("side")
        qty = DEFAULT_QTY
        
        print(f"Received webhook: {payload}")
        print(f"tv symbol: {tv_symbol}")
        
        # Validate trading session
        if not is_trading_session_active():
            logger.warning("Webhook received outside trading session")
            return jsonify({"stat": "error", "reason": "Outside trading session"}), 400
        
        tsym = tv_to_shoonya(tv_symbol)
        scrip_res = api.searchscrip(exchange=DEFAULT_EXCHANGE, searchtext=tsym)
        
       
        if not scrip_res or not scrip_res.get("values"):
            return jsonify({"stat": "error", "reason": f"Cannot resolve symbol {tsym}"}), 400
        
        Shoonya_token = scrip_res["values"][0]["token"]
        actual_tsym = scrip_res["values"][0]["tsym"]
        # feed_tokens[tsym] = Shoonya_token
        with feed_tokens_lock:
            feed_tokens[tsym] = Shoonya_token

        # start_ws_feed(tsym)
        
        # Check reentry limits BEFORE creating trade
        reentry_data = get_or_create_reentry_data(actual_tsym)
        if reentry_data["consecutive_losses"] >= MAX_CONSECUTIVE_LOSSES:
            logger.warning("Webhook blocked for %s - consecutive losses limit reached", actual_tsym)
            return jsonify({
                "stat": "error", 
                "reason": f"Consecutive losses limit ({MAX_CONSECUTIVE_LOSSES}) reached for {actual_tsym}"
            }), 400
        
        if reentry_data["daily_reentry_count"] >= MAX_REENTRY_ATTEMPTS:
            logger.warning("Webhook blocked for %s - daily reentry limit reached", actual_tsym)
            return jsonify({
                "stat": "error", 
                "reason": f"Daily reentry limit ({MAX_REENTRY_ATTEMPTS}) reached for {actual_tsym}"
            }), 400
        
        # Build order parameters
        params = build_order_params(actual_tsym, side, qty)
        
        # ATOMIC check and create to prevent race conditions
        with active_trades_lock:
            existing_trade = active_trades.get(actual_tsym)
            if existing_trade and existing_trade.get("status") in ["PENDING", "SUBMITTED", "ACTIVE"]:
                logger.warning("Duplicate order prevented for %s - existing trade status: %s", 
                             actual_tsym, existing_trade.get("status"))
                return jsonify({
                    "stat": "error", 
                    "reason": f"Trade already exists for {actual_tsym} with status {existing_trade.get('status')}"
                }), 400
            
            # Create trade record immediately to prevent duplicates
        with active_trades_lock:    
            active_trades[actual_tsym] = {
                "side": "LONG" if str(side).strip().upper() in ("BUY", "B", "LONG") else "SHORT",
                "qty": qty,
                "entry_price": None,
                "status": "PENDING",
                "pending_order_params": params,
                "created_at": time.time(),
                "shoonya_symbol": actual_tsym,
                "webhook_payload": payload,
                "is_reentry": False  # Initial trade from webhook
            }
            
            logger.info("New trade created for %s: side=%s qty=%s status=PENDING", 
                       actual_tsym, side, qty)

        # Enqueue order AFTER creating trade record
        enqueue_order(params)
        
        return jsonify({"stat": "ok", "queued_order": params, "symbol": actual_tsym})
        
    except Exception:
        logger.exception("Webhook handler exception")
        return jsonify({"stat": "error", "reason": "exception"}), 500


# ------------------ STATUS ENDPOINT ------------------
@app.route("/status", methods=["GET"])
def status_handler():
    """Get current status of all trades and reentry data"""
    try:
        with active_trades_lock:
            trades_copy = {}
            for sym, trade in active_trades.items():
                # Create a safe copy for JSON serialization
                trade_copy = {}
                for k, v in trade.items():
                    if isinstance(v, Decimal):
                        trade_copy[k] = float(v)
                    elif k in ["webhook_payload", "pending_order_params"]:
                        trade_copy[k] = redact_sensitive(v) if isinstance(v, dict) else v
                    else:
                        trade_copy[k] = v
                trades_copy[sym] = trade_copy
        
        with reentry_data_lock:
            reentry_copy = {}
            for sym, data in symbol_reentry_data.items():
                data_copy = {}
                for k, v in data.items():
                    if isinstance(v, Decimal):
                        data_copy[k] = float(v)
                    elif k == "last_reset_date":
                        data_copy[k] = v.isoformat() if v else None
                    else:
                        data_copy[k] = v
                reentry_copy[sym] = data_copy
        
        return jsonify({
            "stat": "ok",
            "active_trades": trades_copy,
            "reentry_data": reentry_copy,
            "queue_size": order_queue.qsize(),
            "live_prices_count": len(live_prices),
            "trading_session_active": is_trading_session_active(),
            "trading_session_start": trading_session_start.isoformat() if trading_session_start else None,
            "trading_session_end": trading_session_end.isoformat() if trading_session_end else None,
            "config": {
                "trailing_sl_points": float(TRAILING_SL_POINTS),
                "reentry_buffer_points": float(REENTRY_BUFFER_POINTS),
                "max_reentry_attempts": MAX_REENTRY_ATTEMPTS,
                "reentry_precision": float(REENTRY_PRECISION),
                "max_consecutive_losses": MAX_CONSECUTIVE_LOSSES,
                "trading_session_minutes": TRADING_SESSION_MINUTES,
                "intraday_high_low_reset": INTRADAY_HIGH_LOW_RESET
            }
        })
    except Exception:
        logger.exception("Status handler exception")
        return jsonify({"stat": "error", "reason": "exception"}), 500

# ------------------ CONFIGURATION ENDPOINTS ------------------
@app.route("/config", methods=["GET", "POST"])
def config_handler():
    """Get or update configuration parameters"""
    global TRAILING_SL_POINTS, REENTRY_BUFFER_POINTS, MAX_REENTRY_ATTEMPTS
    global REENTRY_PRECISION, MAX_CONSECUTIVE_LOSSES, TRADING_SESSION_MINUTES
    global INTRADAY_HIGH_LOW_RESET
    
    try:
        if request.method == "GET":
            return jsonify({
                "stat": "ok",
                "config": {
                    "trailing_sl_points": float(TRAILING_SL_POINTS),
                    "reentry_buffer_points": float(REENTRY_BUFFER_POINTS),
                    "max_reentry_attempts": MAX_REENTRY_ATTEMPTS,
                    "reentry_precision": float(REENTRY_PRECISION),
                    "max_consecutive_losses": MAX_CONSECUTIVE_LOSSES,
                    "trading_session_minutes": TRADING_SESSION_MINUTES,
                    "intraday_high_low_reset": INTRADAY_HIGH_LOW_RESET
                }
            })
        
        elif request.method == "POST":
            config_data = request.get_json(force=True)
            
            # Update configuration parameters
            if "trailing_sl_points" in config_data:
                TRAILING_SL_POINTS = Decimal(str(config_data["trailing_sl_points"]))
                logger.info("Updated TRAILING_SL_POINTS to %s", TRAILING_SL_POINTS)
            
            if "reentry_buffer_points" in config_data:
                REENTRY_BUFFER_POINTS = Decimal(str(config_data["reentry_buffer_points"]))
                logger.info("Updated REENTRY_BUFFER_POINTS to %s", REENTRY_BUFFER_POINTS)
            
            if "max_reentry_attempts" in config_data:
                MAX_REENTRY_ATTEMPTS = int(config_data["max_reentry_attempts"])
                logger.info("Updated MAX_REENTRY_ATTEMPTS to %s", MAX_REENTRY_ATTEMPTS)
            
            if "reentry_precision" in config_data:
                REENTRY_PRECISION = Decimal(str(config_data["reentry_precision"]))
                logger.info("Updated REENTRY_PRECISION to %s", REENTRY_PRECISION)
            
            if "max_consecutive_losses" in config_data:
                MAX_CONSECUTIVE_LOSSES = int(config_data["max_consecutive_losses"])
                logger.info("Updated MAX_CONSECUTIVE_LOSSES to %s", MAX_CONSECUTIVE_LOSSES)
            
            if "trading_session_minutes" in config_data:
                TRADING_SESSION_MINUTES = int(config_data["trading_session_minutes"])
                initialize_trading_session()  # Reinitialize session times
                logger.info("Updated TRADING_SESSION_MINUTES to %s", TRADING_SESSION_MINUTES)
            
            if "intraday_high_low_reset" in config_data:
                INTRADAY_HIGH_LOW_RESET = bool(config_data["intraday_high_low_reset"])
                logger.info("Updated INTRADAY_HIGH_LOW_RESET to %s", INTRADAY_HIGH_LOW_RESET)
            
            return jsonify({
                "stat": "ok",
                "message": "Configuration updated successfully",
                "config": {
                    "trailing_sl_points": float(TRAILING_SL_POINTS),
                    "reentry_buffer_points": float(REENTRY_BUFFER_POINTS),
                    "max_reentry_attempts": MAX_REENTRY_ATTEMPTS,
                    "reentry_precision": float(REENTRY_PRECISION),
                    "max_consecutive_losses": MAX_CONSECUTIVE_LOSSES,
                    "trading_session_minutes": TRADING_SESSION_MINUTES,
                    "intraday_high_low_reset": INTRADAY_HIGH_LOW_RESET
                }
            })
    
    except Exception:
        logger.exception("Config handler exception")
        return jsonify({"stat": "error", "reason": "exception"}), 500

# ------------------ RESET ENDPOINTS ------------------
@app.route("/reset/<symbol>", methods=["POST"])
def reset_symbol_handler(symbol: str):
    """Reset reentry data for a specific symbol"""
    try:
        with reentry_data_lock:
            if symbol in symbol_reentry_data:
                data = symbol_reentry_data[symbol]
                data["daily_reentry_count"] = 0
                data["consecutive_losses"] = 0
                data["reentry_enabled"] = True
                if INTRADAY_HIGH_LOW_RESET:
                    data["previous_high"] = None
                    data["previous_low"] = None
                logger.info("Reset reentry data for %s", symbol)
                return jsonify({"stat": "ok", "message": f"Reset data for {symbol}"})
            else:
                return jsonify({"stat": "error", "reason": f"No data found for {symbol}"}), 404
    
    except Exception:
        logger.exception("Reset symbol handler exception")
        return jsonify({"stat": "error", "reason": "exception"}), 500

@app.route("/reset/all", methods=["POST"])
def reset_all_handler():
    """Reset all reentry data"""
    try:
        with reentry_data_lock:
            for symbol, data in symbol_reentry_data.items():
                data["daily_reentry_count"] = 0
                data["consecutive_losses"] = 0
                data["reentry_enabled"] = True
                if INTRADAY_HIGH_LOW_RESET:
                    data["previous_high"] = None
                    data["previous_low"] = None
        
        logger.info("Reset all reentry data")
        return jsonify({"stat": "ok", "message": "Reset all reentry data"})
    
    except Exception:
        logger.exception("Reset all handler exception")
        return jsonify({"stat": "error", "reason": "exception"}), 500

# ------------------ EMERGENCY STOP ------------------
@app.route("/emergency_stop", methods=["POST"])
def emergency_stop_handler():
    """Emergency stop - disable all reentries and close active positions"""
    try:
        logger.critical("EMERGENCY STOP TRIGGERED")
        
        # Disable all reentries
        with reentry_data_lock:
            for symbol, data in symbol_reentry_data.items():
                data["reentry_enabled"] = False
        
        # Close all active positions
        with active_trades_lock:
            for symbol, trade in active_trades.items():
                if trade.get("status") == "ACTIVE":
                    side = "SELL" if trade["side"] == "LONG" else "BUY"
                    qty = trade.get("qty", 0)
                    if qty > 0:
                        params = build_order_params(symbol, side, qty, tag="EMERGENCY")
                        enqueue_order(params)
                        trade["status"] = "EMERGENCY_CLOSED"
                        logger.critical("Emergency close order queued for %s: %s %d", symbol, side, qty)
        
        return jsonify({
            "stat": "ok", 
            "message": "Emergency stop executed - all reentries disabled, active positions queued for closure"
        })
    
    except Exception:
        logger.exception("Emergency stop handler exception")
        return jsonify({"stat": "error", "reason": "exception"}), 500

# ------------------ DAILY RESET SCHEDULER ------------------
def daily_reset_scheduler():
    """Daily reset scheduler to reset counters at market open"""
    logger.info("Daily reset scheduler started")
    while not shutdown_event.is_set():
        try:
            now = datetime.now()
            # Reset at 9:00 AM every day
            next_reset = now.replace(hour=9, minute=0, second=0, microsecond=0)
            if now >= next_reset:
                next_reset += timedelta(days=1)
            
            sleep_seconds = (next_reset - now).total_seconds()
            logger.info("Next daily reset scheduled for: %s (in %.1f hours)", 
                       next_reset, sleep_seconds / 3600)
            
            # Sleep until reset time
            end_time = time.time() + sleep_seconds
            while time.time() < end_time and not shutdown_event.is_set():
                safe_sleep(min(300, end_time - time.time()))  # Check every 5 minutes
            
            if shutdown_event.is_set():
                break
            
            # Perform daily reset
            logger.info("Performing daily reset")
            with reentry_data_lock:
                for symbol, data in symbol_reentry_data.items():
                    data["daily_reentry_count"] = 0
                    data["consecutive_losses"] = 0
                    data["last_reset_date"] = datetime.now().date()
                    data["total_trades_today"] = 0
                    data["reentry_enabled"] = True
                    if INTRADAY_HIGH_LOW_RESET:
                        data["previous_high"] = None
                        data["previous_low"] = None
            
            # Reinitialize trading session
            initialize_trading_session()
            
            logger.info("Daily reset completed")
            
        except Exception:
            logger.exception("Daily reset scheduler exception")
            safe_sleep(300)  # Wait 5 minutes before retrying

def feed_watchdog(period=5, stale_threshold=FALLBACK_STALE_SECS):
    while not ws_feed_stop_event.is_set():
        now = time.time()
        with last_tick_lock:
            items = list(last_tick_time.items())
        for tv_sym, ts in items:
            if now - ts > stale_threshold:
                logger.warning("No tick for %s in %.fs -> using REST fallback", tv_sym, now - ts)
                with feed_tokens_lock:
                    token = feed_tokens.get(tv_sym)
                price = get_price_by_token(tv_sym, token)
                if price is not None:
                    with live_prices_lock:
                        live_prices[tv_sym] = price
                    with last_tick_lock:
                        last_tick_time[tv_sym] = now
                    threading.Thread(target=check_trailing_sl_and_reentry, args=(tv_sym, price), daemon=True).start()
        safe_sleep(period)

# start watchdog
threading.Thread(target=feed_watchdog, daemon=True).start()


# ------------------ MAIN ------------------
def main():
    ensure_login()
    initialize_trading_session()

    # Start background threads
    threading.Thread(target=worker, daemon=True).start()
    threading.Thread(target=monitor_trailing_sl, daemon=True).start()
    threading.Thread(target=daily_reset_scheduler, daemon=True).start()
    # start_ws_feed([])  # Start with empty feed
    # Test feed subscription for TV -> Shoonya symbols
    sample_tv_symbols = ["NIFTY251104P26100"]
    for tv_sym in sample_tv_symbols:
        try:
            scripname = tv_to_shoonya(tv_sym)
            res = api.searchscrip(exchange=DEFAULT_EXCHANGE, searchtext=scripname)
            if res and res.get("values"):
                token = res["values"][0]["token"]
                feed_tokens[tv_sym] = token
                logger.info("Feed token mapped: %s -> %s", tv_sym, token)
        except Exception:
            logger.exception("Error mapping feed token for %s", tv_sym)
    
    start_ws_feed(sample_tv_symbols)
    
    logger.info("Starting Flask app on port 8000")
    logger.info("Configuration: SL=%.1f, Buffer=%.1f, MaxReentry=%d, MaxLoss=%d, Session=%dmin", 
               TRAILING_SL_POINTS, REENTRY_BUFFER_POINTS, MAX_REENTRY_ATTEMPTS, 
               MAX_CONSECUTIVE_LOSSES, TRADING_SESSION_MINUTES)
    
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

