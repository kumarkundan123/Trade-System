#!/usr/bin/env python3
"""
Main-LongShort.py
Single-session Shoonya WebSocket, dynamic token subscribe/unsubscribe,
token-based REST fallback, trailing SL & reentry, webhook handler.

Replace placeholders in the API INITIALIZATION and ORDER FUNCTIONS sections
with your real implementations.
"""

import threading
import time
import logging
from decimal import Decimal, InvalidOperation
from typing import Dict, Optional, Tuple, Any
import logging
import threading
import time
import json
from decimal import Decimal, ROUND_HALF_UP, getcontext
from typing import Optional, Dict, Any
from flask import Flask, request, jsonify
from datetime import datetime, timedelta
from api_client import get_api

# Shoonya API client import (assume correct package is installed)

from utils import parse_payload, tv_to_shoonya
# ------------------ SMALL HELPERS & LOCKS ------------------
import threading
from decimal import Decimal
import time


import threading
import time
from decimal import Decimal


# Flask is used only for an example webhook. If you already have a webhook server,
# you can integrate handle_tradingview_webhook(payload) into your existing endpoint.
from flask import Flask, request, jsonify

# ---------- CONFIGURATION (change as needed) ----------
DEFAULT_EXCHANGE = "NFO"            # default exchange; change to "BFO" for Sensex when needed
TRAILING_SL_DEFAULT = Decimal("12") # default trailing stop loss (points)
STABLE_WAIT = 8.0                   # seconds to wait for first tick after WS start
FALLBACK_STALE_SECS = 30.0          # if no tick for this many seconds, fetch via REST
WATCHDOG_PERIOD = 5                 # seconds between watchdog checks
LOG_LEVEL = logging.INFO

# ---------- LOGGING ----------
logging.basicConfig(
    level=LOG_LEVEL,
    format="%(asctime)s %(levelname)s %(name)s:%(funcName)s:%(lineno)d - %(message)s",
)
logger = logging.getLogger("MainLongShort")

# ---------- PLACEHOLDER: YOUR API WRAPPER (Shoonya / Noren) ----------
# You MUST initialize `api` with your authenticated Shoonya API wrapper.
# Example (pseudo):
#   from norenapi import NorenApi
#   api = NorenApi()
#   api.set_session(...); api.login(...); # etc.
api = None  # <-- REPLACE with your initialized, authenticated API instance

# ---------- THREAD-SAFE GLOBAL STATE ----------
feed_tokens: Dict[str, str] = {}        # tv_sym -> feed token
feed_tokens_lock = threading.RLock()

live_prices: Dict[str, Decimal] = {}    # tradingsymbol -> current price
live_prices_lock = threading.RLock()

last_tick_time: Dict[str, float] = {}   # tradingsymbol -> epoch timestamp
last_tick_lock = threading.RLock()

active_trades: Dict[str, Dict[str, Any]] = {}  # tv_sym -> trade metadata
active_trades_lock = threading.RLock()

# WebSocket control primitives
ws_feed_stop_event = threading.Event()
ws_ready_event = threading.Event()

# Thread handle for main feed (optional)
ws_feed_thread: Optional[threading.Thread] = None

# ---------- UTILITIES ----------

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
    """
    Normalize various incoming side strings to 'LONG' or 'SHORT'.
    TradingView in your setup sends 'LONG' or 'SHORT', but we accept others.
    """
    if side is None:
        return "SHORT"
    s = str(side).strip().upper()
    if s in ("LONG", "BUY", "B"):
        return "LONG"
    return "SHORT"
# ---------- LTP FETCHER (used for REST fallback and sanity checks) ----------

def get_ltp(tradingsymbol: str, exchange: str = DEFAULT_EXCHANGE) -> Optional[Decimal]:
    """
    Fetch the last traded price (LTP) for a given trading symbol.
    Tries Shoonya get_quotes first (token-based if possible).
    Returns Decimal or None.
    """
    try:
        # 1️⃣ Try to find the token if already cached
        with feed_tokens_lock:
            token = feed_tokens.get(tradingsymbol)

        if token:
            try:
                res = api.get_quotes(exchange, token)
            except TypeError:
                # Some wrappers use get_quotes(token)
                res = api.get_quotes(token)

            if res:
                if isinstance(res, dict) and res.get("lp"):
                    return safe_decimal(res["lp"])
                elif isinstance(res, list) and len(res) > 0 and "lp" in res[0]:
                    return safe_decimal(res[0]["lp"])

        # 2️⃣ If token not found or get_quotes failed, try searchscrip + get_quotes
        try:
            res = api.searchscrip(exchange=exchange, stext=tradingsymbol)
            if res and isinstance(res, dict) and res.get("values"):
                token = res["values"][0].get("token")
                if token:
                    with feed_tokens_lock:
                        feed_tokens[tradingsymbol] = token
                    q = api.get_quotes(exchange, token)
                    if q and isinstance(q, dict) and q.get("lp"):
                        return safe_decimal(q["lp"])
        except Exception:
            pass

        logger.warning("LTP not found for %s", tradingsymbol)
        return None

    except Exception:
        logger.exception("get_ltp failed for %s", tradingsymbol)
        return None

# ---------- API HELPER (token-based quote retrieval with wrapper-compatibility) ----------

def get_price_by_token(tv_sym: str, token: Optional[str], exchange: str = DEFAULT_EXCHANGE) -> Optional[Decimal]:
    """
    Prefer token-based get_quotes to avoid SearchScrip misses.
    If token-based fails, fall back to get_ltp(tv_sym).
    Returns Decimal or None.
    """
    try:
        if token:
            try:
                q = api.get_quotes(token)  # some wrappers accept token only
            except TypeError:
                try:
                    q = api.get_quotes(exchange, token)
                except TypeError:
                    q = None
            # Parse typical wrapper results
            if q:
                if isinstance(q, dict) and "lp" in q:
                    return safe_decimal(q.get("lp"))
                if isinstance(q, list) and len(q) > 0 and isinstance(q[0], dict) and "lp" in q[0]:
                    return safe_decimal(q[0].get("lp"))
        # Token-based didn't produce price — fallback to get_ltp() (your existing helper)
        try:
            lp = get_ltp(tv_sym, exchange=exchange)
        except NameError:
            # If you don't have get_ltp implemented, try to parse by SearchScrip (not ideal)
            lp = None
        return safe_decimal(lp)
    except Exception:
        logger.exception("get_price_by_token failed for %s (token=%s)", tv_sym, token)
        return None

# ---------- PLACEHOLDERS: ORDER FUNCTIONS (REPLACE WITH YOUR REAL IMPLEMENTATIONS) ----------
# These functions are intentionally small wrappers/placeholders. Replace their internal logic
# with your actual order placement and account management code.

# ---------- LIVE ORDER FUNCTIONS FOR SHOONYA ----------

def place_market_order(tv_sym: str, side: str, qty: int) -> dict:
    """
    Place a market order using Shoonya API.
    side: 'LONG' = BUY, 'SHORT' = SELL
    """
    try:
        bs = "B" if side.upper() == "LONG" else "S"
        order = api.place_order(
            buy_or_sell=bs,
            product_type="M",              # Modify as needed: 'I' for intraday, etc.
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
    """
    Place stop-loss order in opposite direction to close trade.
    """
    try:
        bs = "S" if side.upper() == "LONG" else "B"
        order = api.place_order(
            buy_or_sell=bs,
            product_type="M",
            exchange=DEFAULT_EXCHANGE,
            tradingsymbol=tv_sym,
            quantity=qty,
            discloseqty=0,
            price_type="MKT",             # stop-loss market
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
    """
    Re-enter position in same direction after SL if criteria met.
    """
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

def get_qty_for_symbol(tv_sym: str) -> int:
    """
    Determine quantity per active trade based on your config/risk. Placeholder uses 1.
    """
    return 75

# ---------- TRAILING SL & REENTRY LOGIC ----------
def check_trailing_sl_and_reentry(tv_sym: str, price: Decimal):
    """
    Background worker to evaluate trailing SL and potential reentry for a given symbol price update.
    This is intentionally conservative and uses active_trades_lock to avoid races.
    """
    try:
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

            # initialize if missing
            if entry_price is None:
                entry_price = price
                trade["entry_price"] = float(entry_price)

            if side == "LONG":
                if highest is None or price > highest:
                    trade["highest"] = float(price)
                    highest = price
                # compute SL level
                sl_price = None
                if highest is not None:
                    sl_price = highest - trailing_sl
                # SL hit?
                if sl_price is not None and price <= sl_price:
                    logger.info("Trailing SL hit (LONG) for %s: price=%s sl=%s", tv_sym, price, sl_price)
                    # close via SL order asynchronously
                    threading.Thread(target=_handle_sl_hit, args=(tv_sym, trade, price), daemon=True).start()
                    return

            else:  # SHORT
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

            # update last_update timestamp
            trade["last_update"] = time.time()

    except Exception:
        logger.exception("Error in check_trailing_sl_and_reentry for %s", tv_sym)

def _handle_sl_hit(tv_sym: str, trade: Dict[str, Any], hit_price: Decimal):
    """
    Called when SL is hit. Places SL order, updates active_trades,
    and optionally evaluates reentry rules.
    """
    try:
        side = trade.get("side")
        qty = trade.get("qty", get_qty_for_symbol(tv_sym))
        # For LONG, SL means SELL; for SHORT, SL means BUY
        if side == "LONG":
            place_sl_order(tv_sym, "SELL", qty, hit_price)
        else:
            place_sl_order(tv_sym, "BUY", qty, hit_price)

        # mark trade closed (conservative)
        with active_trades_lock:
            closed = active_trades.pop(tv_sym, None)

        # Basic reentry placeholder logic: you can replace with your specific rule
        # Example: if price retraces above previous highest + buffer then reentry
        if closed:
            # Save needed info for reentry check elsewhere or trigger immediate reentry decision
            prev_side = closed.get("side")
            reentry_buffer = safe_decimal(closed.get("reentry_buffer", "1")) or Decimal("1")
            # Implement your reentry rules here — I leave placeholder to call your function
            # e.g., if prev_side == "LONG" and current_price > closed["highest"] + reentry_buffer: place_reentry_order
            logger.info("Trade closed for %s, reentry logic placeholder executed", tv_sym)

    except Exception:
        logger.exception("Error handling SL hit for %s", tv_sym)

# ---------- SUBSCRIBE/UNSUBSCRIBE HELPERS ----------

from typing import Optional

def subscribe_token(tv_sym: str, token: Optional[str]) -> bool:
    """Subscribe safely to a Shoonya token."""
    if not token:
        logger.warning("subscribe_token: No token for %s", tv_sym)
        return False

    try:
        sub_str = f"{DEFAULT_EXCHANGE}|{token}"
        api.subscribe(sub_str)
        logger.info("✅ Subscribed: %s (Token: %s)", tv_sym, token)
        return True

    except TypeError as te:
        logger.error("❌ TypeError subscribing %s -> %s | %s", tv_sym, token, te)
        return False

    except Exception as e:
        logger.exception("❌ Failed to subscribe %s (token=%s): %s", tv_sym, token, e)
        return False


def unsubscribe_token(token: Optional[str]) -> bool:
    """Unsubscribe safely from a Shoonya token."""
    if not token:
        logger.warning("unsubscribe_token: No token provided.")
        return False

    try:
        unsub_str = f"{DEFAULT_EXCHANGE}|{token}"
        api.unsubscribe(unsub_str)
        logger.info("🟡 Unsubscribed token: %s", token)
        return True

    except TypeError as te:
        logger.error("❌ TypeError unsubscribing token %s | %s", token, te)
        return False

    except Exception as e:
        logger.exception("❌ Failed to unsubscribe token %s: %s", token, e)
        return False


# ---------- WEBSOCKET CALLBACKS & WORKER (single-session) ----------

def on_tick(tick_data: dict):
    """
    Fast callback invoked by Shoonya API for incoming ticks.
    Updates live_prices and timestamps and dispatches SL checks in background.
    """
    try:
        tsym = tick_data.get("ts") or tick_data.get("symbol")
        lp = tick_data.get("lp")
        if not tsym or lp is None:
            if logger.isEnabledFor(logging.DEBUG):
                logger.debug("Ignored tick (missing ts/lp): %s", tick_data)
            return
        price = safe_decimal(lp)
        if price is None:
            logger.warning("Invalid lp in tick for %s: %s", tsym, lp)
            return

        with live_prices_lock:
            live_prices[tsym] = price
        with last_tick_lock:
            last_tick_time[tsym] = time.time()

        # Mark readiness when first tick arrives
        if not ws_ready_event.is_set():
            ws_ready_event.set()
            logger.info("WebSocket readiness event set (first tick received)")

        # Keep on_tick lightweight — call heavy logic asynchronously
        threading.Thread(target=check_trailing_sl_and_reentry, args=(tsym, price), daemon=True).start()

    except Exception:
        logger.exception("Exception in on_tick: %s", tick_data)

def on_error_cb(error: Any):
    """
    Called on websocket error — fill fallback prices and dispatch check for each token.
    """
    logger.warning("WebSocket error: %s", error)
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

def start_global_ws():
    """
    Start the Shoonya websocket once for the application.
    Must be called after `api` is initialized and authenticated.
    """
    global ws_feed_thread
    # Prevent double-start
    if ws_feed_thread and ws_feed_thread.is_alive():
        logger.info("WebSocket already started (thread alive).")
        return

    # Start in a background thread that simply calls api.start_websocket which itself
    # typically runs background threads and returns quickly.
    def _starter():
        try:
            logger.info("Calling api.start_websocket() — subscribe_callback=on_tick")
            api.start_websocket(order_update_callback=None, subscribe_callback=on_tick)
        except Exception:
            logger.exception("api.start_websocket raised an exception")

    ws_feed_thread = threading.Thread(target=_starter, daemon=True)
    ws_feed_thread.start()

    # Wait up to STABLE_WAIT for first tick readiness (on_tick sets ws_ready_event)
    ws_ready_event.clear()
    # logger.info("Waiting up to %.1fs for first tick after websocket start...", STABLE_WAIT)
    # got_ready = ws_ready_event.wait(timeout=STABLE_WAIT)
    # if got_ready:
    #     logger.info("WebSocket produced first tick — considered ready.")
    # else:
    #logger.warning("WebSocket did not produce first tick within %.1fs — rely on REST fallback until ticks arrive", STABLE_WAIT)
    # populate current feed via REST for known tokens
    with feed_tokens_lock:
        items = list(feed_tokens.items())
    for tv_sym, token in items:
        price = get_price_by_token(tv_sym, token)
        if price is not None:
            with live_prices_lock:
                live_prices[tv_sym] = price
            with last_tick_lock:
                last_tick_time[tv_sym] = time.time()
            logger.info("Fallback (API) populated price for %s = %s", tv_sym, price)

# ---------- WATCHDOG ----------
def feed_watchdog(period: int = WATCHDOG_PERIOD, stale_threshold: float = FALLBACK_STALE_SECS):
    while not ws_feed_stop_event.is_set():
        now = time.time()
        with last_tick_lock:
            items = list(last_tick_time.items())
        for tsym, ts in items:
            if now - ts > stale_threshold:
                logger.warning("No tick for %s in %.1fs — performing REST fallback", tsym, now - ts)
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

# ---------- WEBHOOK HANDLER (Flask example) ----------
app = Flask(__name__)

@app.route("/webhook", methods=["POST"])
def webhook_endpoint():
    """
    Example webhook endpoint for TradingView. Expects JSON payload with at least:
      - 'symbol': the trading symbol string (e.g., "NIFTY251104P26100")
      - 'side' : 'LONG' or 'SHORT' (per your input)
    Optional:
      - 'qty', 'trailing_sl', 'reentry_buffer'
    This handler resolves token, subscribes to feed, places initial market order, and registers trade.
    """
    try:
        payload = request.get_json(force=True)
        if not payload:
            return jsonify({"status": "error", "reason": "empty payload"}), 400

        # Accept either 'symbol' or 'underlying' as the field name
        trading_symbol = payload.get("symbol") or payload.get("underlying") or payload.get("trading_symbol")
        
        # sample_tv_symbols = 'NIFTY251104P26000'
        # trading_symbol = sample_tv_symbols

        tv_sym = tv_to_shoonya(trading_symbol)
        # tv_sym = 'NIFTY04NOV25P26000'
        raw_side = payload.get("side")
        if tv_sym is None or raw_side is None:
            logger.warning("Invalid webhook payload: %s", payload)
            return jsonify({"status": "error", "reason": "missing symbol or side"}), 400

        side_norm = normalize_to_long_short(raw_side)
        qty = int(payload.get("qty") or get_qty_for_symbol(tv_sym) or 1)
        trailing_sl = safe_decimal(payload.get("trailing_sl")) or TRAILING_SL_DEFAULT
        reentry_buffer = safe_decimal(payload.get("reentry_buffer")) or Decimal("1")

        # Resolve token: prefer cached token, else lookup via SearchScrip
        token = None
        with feed_tokens_lock:
            token = feed_tokens.get(tv_sym)

        if not token:
            try:
                # This is wrapper-specific: you may have searchscrip(exchange, stext) returning a dict
                res = api.searchscrip(exchange=DEFAULT_EXCHANGE, searchtext=tv_sym)
                if res and isinstance(res, dict) and res.get("values"):
                    token = res["values"][0].get("token")
            except Exception:
                logger.exception("searchscrip failed for %s", tv_sym)
            if token:
                with feed_tokens_lock:
                    feed_tokens[tv_sym] = token

        # Unsubscribe any previous tokens (single-active-trade mode).
        prev_token = None
        with feed_tokens_lock:
            for k in list(feed_tokens.keys()):
                if k != tv_sym:
                    prev_token = feed_tokens.pop(k, None)
                    if prev_token:
                        unsubscribe_token(prev_token)

        # Subscribe new token
        subscribed = subscribe_token(tv_sym, token)

        # Place initial market order asynchronously and register trade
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
    """
    Place initial market order (non-blocking) and register active_trades entry.
    """
    try:
        order_result = place_market_order(tv_sym, side_norm, qty)
        entry_price = None
        if order_result and order_result.get("avg_price"):
            entry_price = safe_decimal(order_result.get("avg_price"))
        # fallback to live_prices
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

# ---------- MAIN ENTRY ----------
def main():
    global api, ws_feed_thread

    # ----------------- API INITIALIZATION -----------------
    # TODO: initialize your Shoonya / Noren API wrapper here **and authenticate**.
    # Example pseudo-code (replace with your real login code):
    # from norenpy import NorenApi
    # api = NorenApi(...)
    # api.login(userid=..., password=..., ...)
    # ----------------- API INITIALIZATION -----------------
    # from NorenApi import NorenApi

    WEBHOOK_SECRET = 'https://d67141bd9a47.ngrok-free.app/webhook'
    USER = 'FN100750'
    PASSWORD = 'Adib$1985'
    VCODE = 'FN100750_U'
    APPKEY = '69cfd90bfff4fa135af8f2e7df2d1d6d'
    IMEI = 'abc1234'
    TOKEN = 'ZI5ZAX3S7352XNT7Y4775BI5SP57V32J'

    logger.info("Initializing Shoonya API session for %s", USER)
    api = get_api()

    try:
        login_res = api.login(userid=USER, password=PASSWORD, vendor_code=VCODE,
                                 api_secret=APPKEY, imei=IMEI, token=TOKEN)

        if login_res and login_res.get("stat") == "Ok":
            logger.info("Shoonya login successful for %s", USER)
        else:
            logger.error("Shoonya login failed: %s", login_res)
            return

    except Exception as e:
        logger.exception("Login exception: %s", e)
        return

    if api is None:
        logger.error("API wrapper 'api' is not initialized. Edit the file to initialize your Shoonya API wrapper.")
        return

    # Start global websocket once (single session)
    start_global_ws()

    # Start watchdog thread to detect stale tokens
    threading.Thread(target=feed_watchdog, daemon=True).start()
    flask_port = 8000
    logger.info("Starting webhook server on port %d", flask_port)
    app.run(host="0.0.0.0", port=flask_port)

if __name__ == "__main__":
    main()
