#!/usr/bin/env python3
"""
feed_skeleton.py

Minimal, decoupled skeleton:
 - login
 - start websocket on the MAIN THREAD (anchor)
 - subscribe helper (searchscrip + subscribe)
 - lightweight on_tick that updates shared live_prices
 - a background strategy worker that reads live_prices (non-blocking)
 - graceful shutdown

Usage:
 - Ensure api_client.get_api() exists and returns your Shoonya API wrapper
 - Set environment vars for credentials OR ensure get_api() returns an authenticated client
 - Run: python feed_skeleton.py
"""

import os
import signal
import threading
import time
import logging
from decimal import Decimal, InvalidOperation
from typing import Dict, Optional
from datetime import datetime
from api_client import get_api  # must exist; should return Shoonya client
# from utils import tv_to_shoonya  # optionally use this if you accept TV symbols

# -------- CONFIG --------
DEFAULT_EXCHANGE = os.environ.get("SHOONYA_DEFAULT_EXCHANGE", "NFO")
USER = os.environ.get("SHOONYA_USER", "FN100750")
PASSWORD = os.environ.get("SHOONYA_PASSWORD", 'Adib$1985')
VCODE = os.environ.get("SHOONYA_VCODE", "FN100750_U")
APPKEY = os.environ.get("SHOONYA_APPKEY", '69cfd90bfff4fa135af8f2e7df2d1d6d')
IMEI = os.environ.get("SHOONYA_IMEI", "abc1234")
TOKEN = os.environ.get("SHOONYA_TOKEN", 'ZI5ZAX3S7352XNT7Y4775BI5SP57V32J')
TOKEN = os.environ.get("SHOONYA_TOKEN", None)  # optional

LOG_LEVEL = logging.INFO if os.environ.get("DEBUG") is None else logging.DEBUG

# Example symbols to subscribe (change as needed for your test)
EXAMPLE_SYMBOLS = [
    # use the exact trading symbol your broker expects
    "NIFTY04NOV25P26000",
    # "NIFTY04NOV25P25900"
]

# -------- LOGGING --------
logging.basicConfig(level=LOG_LEVEL, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("feed_skeleton")

# -------- GLOBALS & THREAD-SAFE SHARED STATE --------
api = None  # populated in main()
live_prices: Dict[str, Decimal] = {}
live_prices_lock = threading.RLock()

feed_tokens: Dict[str, str] = {}      # tv_sym -> token
feed_tokens_lock = threading.RLock()

token_to_tv: Dict[str, str] = {}      # token -> tv_sym
token_to_tv_lock = threading.RLock()

subscribed_tokens = set()             # set of token strings
subscribed_tokens_lock = threading.RLock()

stop_event = threading.Event()

# -------- HELPERS --------
def safe_decimal(v) -> Optional[Decimal]:
    try:
        return Decimal(str(v))
    except (InvalidOperation, TypeError, ValueError):
        return None

def register_token_mapping(tv_sym: str, token: str):
    with feed_tokens_lock, token_to_tv_lock:
        feed_tokens[tv_sym] = str(token)
        token_to_tv[str(token)] = tv_sym

def token_to_symbol(token: str) -> Optional[str]:
    with token_to_tv_lock:
        return token_to_tv.get(str(token))

# -------- SUBSCRIPTION HELPERS --------
def search_token_for_symbol(tv_sym: str) -> Optional[str]:
    """
    Use api.searchscrip to find the token for a tradingsymbol.
    Returns token as string or None.
    """
    try:
        # wrapper may accept different arg names; this matches common versions
        res = api.searchscrip(exchange=DEFAULT_EXCHANGE, searchtext=tv_sym)
        logger.debug("searchscrip(%s) -> %s", tv_sym, res)
        if res and isinstance(res, dict) and res.get("values"):
            token = res["values"][0].get("token")
            if token:
                register_token_mapping(tv_sym, str(token))
                return str(token)
    except Exception as e:
        logger.exception("search_token_for_symbol failed for %s: %s", tv_sym, e)
    return None

def subscribe_by_symbol(tv_sym: str) -> bool:
    """
    Searches and subscribes to the token for tv_sym.
    Return True on subscribe success.
    """
    try:
        with feed_tokens_lock:
            token = feed_tokens.get(tv_sym)
        if not token:
            token = search_token_for_symbol(tv_sym)
            if not token:
                logger.warning("Token not found for %s", tv_sym)
                return False

        sub_str = f"{DEFAULT_EXCHANGE}|{token}"
        with subscribed_tokens_lock:
            if token in subscribed_tokens:
                logger.info("Already subscribed to %s (%s)", tv_sym, token)
                return True
        api.subscribe(sub_str)
        with subscribed_tokens_lock:
            subscribed_tokens.add(token)
        logger.info("Subscribed to %s (%s)", tv_sym, token)
        return True
    except Exception:
        logger.exception("subscribe_by_symbol failed for %s", tv_sym)
        return False

# -------- ON_TICK (lightweight) --------
def on_tick(tick_data: dict):
    """
    Called by Shoonya websocket when a tick arrives.
    Keep this minimal: update shared live_prices and timestamp.
    """
    try:
        # common fields: 'tk' = token, 'lp' = last price, 'ts' or 'symbol' may be tv_sym
        token = tick_data.get("tk") or tick_data.get("token")
        tv_sym = tick_data.get("ts") or tick_data.get("symbol")
        lp = tick_data.get("lp") or tick_data.get("last_price") or tick_data.get("ltp")

        if token and not tv_sym:
            tv_sym = token_to_symbol(token)

        if not tv_sym or lp is None:
            logger.debug("Ignored tick (missing symbol/lp): %s", tick_data)
            return

        price = safe_decimal(lp)
        if price is None:
            logger.debug("Ignored tick (invalid price): %s", tick_data)
            return

        with live_prices_lock:
            live_prices[tv_sym] = price

        # optional: quick log
        logger.debug("Tick | %s | %s", tv_sym, price)

    except Exception:
        logger.exception("Exception in on_tick: %s", tick_data)

# -------- STRATEGY WORKER (background) --------
def strategy_worker(poll_seconds: float = 1.0):
    """
    Example strategy worker that reads live_prices periodically.
    Keep strategy logic non-blocking and thread-safe.
    """
    logger.info("Strategy worker started.")
    try:
        while not stop_event.is_set():
            with live_prices_lock:
                snapshot = dict(live_prices)
            # Example: log snapshot size and head
            if snapshot:
                # don't do heavy computation here; call other threads if needed
                for sym, price in snapshot.items():
                    logger.debug("Strategy sees %s -> %s", sym, price)
            time.sleep(poll_seconds)
    except Exception:
        logger.exception("Strategy worker crashed.")
    logger.info("Strategy worker exiting.")

# -------- GRACEFUL SHUTDOWN HANDLER --------
def _signal_handler(sig, frame):
    logger.info("Signal %s received: shutting down...", sig)
    stop_event.set()
    # try to unsubscribe and stop websocket if api supports
    try:
        with subscribed_tokens_lock:
            for token in list(subscribed_tokens):
                try:
                    api.unsubscribe(f"{DEFAULT_EXCHANGE}|{token}")
                except Exception:
                    logger.debug("unsubscribe failed for token %s", token)
    except Exception:
        logger.exception("Error while unsubscribing during shutdown")

    try:
        if hasattr(api, "stop_websocket"):
            api.stop_websocket()
    except Exception:
        logger.debug("stop_websocket not available or failed")

    # allow threads to exit
    time.sleep(0.5)
    logger.info("Exiting process.")
    os._exit(0)

signal.signal(signal.SIGINT, _signal_handler)
signal.signal(signal.SIGTERM, _signal_handler)

# -------- MAIN: login, start ws on main thread, subscribe, block --------
def main():
    global api
    
    logger.info("Initializing API client via api_client.get_api()")
    api = get_api()
    
    if api is None:
        logger.error("get_api() returned None. Fix api_client.get_api(). Exiting.")
        return

    # If wrapper exposes login, call it (only if credentials are present)
    try:
        if hasattr(api, "login"):
            if PASSWORD is None or APPKEY is None:
                logger.info("PASSWORD or APPKEY not provided via env - skipping login() call (assuming get_api did auth).")
            else:
                logger.info("Calling api.login()")
                login_res = api.login(userid=USER, password=PASSWORD, vendor_code=VCODE,
                                      api_secret=APPKEY, imei=IMEI, token=TOKEN)
                logger.info("login_res: %s", login_res)
                if not (login_res and login_res.get("stat") == "Ok"):
                    logger.error("Login failed or returned unexpected response. Check credentials.")
                    # don't exit automatically — sometimes get_api already returned authenticated client
    except Exception:
        logger.exception("Login call failed; continuing assuming get_api provided authenticated client.")

    # Start strategy worker in background
    strategy_thread = threading.Thread(target=strategy_worker, daemon=True)
    strategy_thread.start()

    # Start websocket on MAIN THREAD.
    # Many Shoonya wrappers either block or spawn internal threads; we make websocket the anchor by
    # starting it here and then subscribing after a short sleep to allow handshake.
    logger.info("Starting websocket (main thread will hold) with subscribe_callback=on_tick")
    try:
        # start websocket (may start internal threads or block; behavior depends on wrapper)
        api.start_websocket(order_update_callback=None, subscribe_callback=on_tick)
    except Exception as e:
        # If start_websocket raises immediately, log it but continue (some wrappers return immediately)
        logger.exception("api.start_websocket raised an exception (continuing): %s", e)

    # Give websocket a short moment to connect
    time.sleep(1.5)

    # Subscribe example symbols (you can call subscribe_by_symbol anytime later)
    for s in EXAMPLE_SYMBOLS:
        ok = subscribe_by_symbol(s)
        if not ok:
            logger.warning("Failed to subscribe %s. Check symbol/token.", s)

    # Now keep the main thread alive — but the websocket is the anchor (we're on main thread).
    # If your wrapper's start_websocket is blocking, this loop won't run; that's fine.
    logger.info("Main thread entering wait loop — websocket should be anchored here.")
    try:
        while True:
            # optional: print a heartbeat every 10s
            logger.debug("Main heartbeat. Subscribed tokens: %s", list(subscribed_tokens))
            time.sleep(10)
    except KeyboardInterrupt:
        logger.info("KeyboardInterrupt received — shutting down.")
        _signal_handler("SIGINT", None)

if __name__ == "__main__":
    main()
