# feed_service.py
import time
import threading
import logging
from decimal import Decimal

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("FeedService")

DEFAULT_EXCHANGE = "NFO"

def _to_decimal(v):
    try:
        return Decimal(str(v))
    except Exception:
        return None

def start_feed_thread(api, symbol: str, shared: dict):
    """
    Start a thread that runs the websocket feed for `symbol`.
    `shared` must be a dict containing references to the main program's:
      - feed_tokens, feed_tokens_lock
      - token_to_tv, token_to_tv_lock
      - subscribed_set, subscribed_set_lock
      - live_prices, live_prices_lock
      - last_tick_time, last_tick_lock
      - ws_ready_event (threading.Event)
      - feed_thread_stop (threading.Event)
      - feed_last_global (a dict like {'value': None}) -> will be updated
      - check_trailing_sl_and_reentry (callable)
    This function returns the Thread object.
    """
    def on_tick(tick_data: dict):
        try:
            token = tick_data.get("tk") or tick_data.get("token")
            tv_sym = tick_data.get("ts") or tick_data.get("symbol")
            lp = tick_data.get("lp") or tick_data.get("last_price") or tick_data.get("ltp")

            if token and not tv_sym:
                with shared['token_to_tv_lock']:
                    tv_sym = shared['token_to_tv'].get(str(token))

            if not tv_sym or lp is None:
                if logger.isEnabledFor(logging.DEBUG):
                    logger.debug("Ignored tick (missing symbol/lp): %s", tick_data)
                return

            price = _to_decimal(lp)
            if price is None:
                logger.warning("Invalid lp in tick for %s: %s", tv_sym, lp)
                return

            with shared['live_prices_lock']:
                shared['live_prices'][tv_sym] = price
            with shared['last_tick_lock']:
                shared['last_tick_time'][tv_sym] = time.time()

            # update global last tick container
            shared['feed_last_global']['value'] = time.time()

            if not shared['ws_ready_event'].is_set():
                shared['ws_ready_event'].set()
                logger.info("WebSocket readiness event set (first tick received)")

            # offload heavy logic to the main's function reference
            try:
                # call main's check_trailing_sl_and_reentry if provided
                if 'check_trailing_sl_and_reentry' in shared and callable(shared['check_trailing_sl_and_reentry']):
                    threading.Thread(target=shared['check_trailing_sl_and_reentry'],
                                     args=(tv_sym, price), daemon=True).start()
            except Exception:
                logger.exception("Failed to call check_trailing_sl_and_reentry")

        except Exception:
            logger.exception("Exception in feed_service.on_tick: %s", tick_data)

    def _resubscribe_all():
        with shared['subscribed_set_lock']:
            to_resub = list(shared['subscribed_set'])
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

    def _feed_worker():
        backoff = max(1.0, float(shared.get('MIN_RESTART_BACKOFF', 1.0)))
        max_backoff = max(10.0, float(shared.get('MAX_RESTART_BACKOFF', 60.0)))
        logger.info("FeedService worker starting for %s", symbol)

        while not shared['feed_thread_stop'].is_set():
            try:
                shared['ws_ready_event'].clear()
                logger.info("Calling api.start_websocket() (subscribe_callback=on_tick)")
                api.start_websocket(order_update_callback=None, subscribe_callback=on_tick)
                time.sleep(2)
                # re-subscribe known tokens
                _resubscribe_all()

                # wait for first tick or timeout
                shared['feed_last_global']['value'] = None
                got = shared['ws_ready_event'].wait(timeout=shared.get('STABLE_WAIT', 8.0))
                if not got:
                    logger.warning("WebSocket did not produce first tick within %.1fs.", shared.get('STABLE_WAIT', 8.0))

                # subscribe the provided symbol (ensure token mapping)
                try:
                    res = api.searchscrip(exchange=DEFAULT_EXCHANGE, searchtext=symbol)
                    if res and isinstance(res, dict) and res.get("values"):
                        token = res["values"][0].get("token")
                        if token:
                            with shared['feed_tokens_lock']:
                                shared['feed_tokens'][symbol] = token
                            with shared['token_to_tv_lock']:
                                shared['token_to_tv'][str(token)] = symbol
                            api.subscribe(f"{DEFAULT_EXCHANGE}|{token}")
                            with shared['subscribed_set_lock']:
                                shared['subscribed_set'].add((symbol, str(token)))
                            logger.info("Subscribed to %s token=%s", symbol, token)
                    else:
                        logger.warning("searchscrip didn't return token for %s", symbol)
                except Exception:
                    logger.exception("searchscrip/subscribe failed for %s", symbol)

                # monitor ticks and restart if stale
                while not shared['feed_thread_stop'].is_set():
                    last = shared['feed_last_global']['value']
                    now = time.time()
                    idle = (now - last) if last else None
                    if idle is not None and idle > shared.get('TICK_STALE_SECONDS', 30.0):
                        logger.warning("No ticks for %.1fs (>%s) — restarting websocket.", idle, shared.get('TICK_STALE_SECONDS', 30.0))
                        try:
                            if hasattr(api, "stop_websocket"):
                                api.stop_websocket()
                        except Exception:
                            logger.debug("api.stop_websocket not available or failed.")
                        break
                    time.sleep(1.0)
            except Exception:
                logger.exception("FeedService worker caught exception while running websocket.")

            if shared['feed_thread_stop'].is_set():
                break
            logger.info("FeedService sleeping for %.1fs before restart (backoff).", backoff)
            time.sleep(backoff)
            backoff = min(backoff * 2, max_backoff)

        logger.info("FeedService worker exiting cleanly for %s", symbol)

    # start the thread (non-daemon so it survives main startup)
    t = threading.Thread(target=_feed_worker, daemon=False, name=f"feed-{symbol}")
    t.start()
    return t
