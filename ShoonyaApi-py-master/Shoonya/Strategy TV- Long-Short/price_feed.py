# price_feed.py
import threading
import time
import json
import logging
from decimal import Decimal
from typing import Optional, Dict, Set

logger = logging.getLogger(__name__)

class PriceFeedBase:
    """Interface / base class for pluggable feeds"""
    def subscribe(self, symbol_or_token: str) -> None: raise NotImplementedError
    def unsubscribe(self, symbol_or_token: str) -> None: raise NotImplementedError
    def get_last_price(self, symbol_or_token: str) -> Optional[Decimal]: raise NotImplementedError
    def close(self) -> None: raise NotImplementedError

class ShoonyaPriceFeed(PriceFeedBase):
    """
    Shoonya feed that:
      - Maintains symbol->token and token->symbol maps
      - Accepts either "tsym" (e.g. 'NIFTY28OCT25P26200') or token ('59034') for subscribe/get_last_price
      - Uses api.searchscrip() to resolve tokens when needed
      - Uses api.start_websocket() if available (preferred), otherwise expects manual websocket injection
      - Keeps an in-memory thread-safe LTP cache
    """
    def __init__(self, api_client, exchange="NFO", uid=None):
        self.api = api_client
        self.exchange = exchange
        self.uid = uid  # optional user id for websocket start if needed
        self.lock = threading.RLock()
        self.symbol_to_token: Dict[str, str] = {}
        self.token_to_symbol: Dict[str, str] = {}
        self.subscribed_tokens: Set[str] = set()
        self.ltp_cache: Dict[str, Decimal] = {}
        self.feed_opened = False

        # If the api has start_websocket, we will use it (this is the recommended path)
        # Otherwise we expect some other websocket mechanism to call our feed_update callback.
        self._use_api_ws = hasattr(self.api, "start_websocket")
        if self._use_api_ws:
            # start websocket in background thread so constructor is non-blocking
            t = threading.Thread(target=self._start_api_ws, daemon=True, name="ShoonyaAPIWSStarter")
            t.start()

    # ----------------------------
    # Utility: resolve token for a symbol using api.searchscrip()
    # ----------------------------
    def resolve_token(self, tsym: str) -> Optional[str]:
        with self.lock:
            if tsym in self.symbol_to_token:
                return self.symbol_to_token[tsym]

        try:
            resp = self.api.searchscrip(exchange=self.exchange, searchtext=tsym)
            if not resp or "values" not in resp:
                return None
            # pick the best matching scrip — first result
            s = resp["values"][0]
            token = str(s.get("token"))
            resolved_tsym = s.get("tsym") or s.get("symname") or tsym
            with self.lock:
                self.symbol_to_token[resolved_tsym] = token
                self.token_to_symbol[token] = resolved_tsym
            return token
        except Exception:
            logger.exception("resolve_token failed for %s", tsym)
            return None

    # ----------------------------
    # Public API
    # ----------------------------
    def subscribe(self, symbol_or_token: str) -> None:
        """
        Accepts either:
          - token string (digits), e.g. '59034' or 'NFO|59034'
          - trading symbol string, e.g. 'NIFTY28OCT25P26200' (will resolve to token)
        """
        token = None
        # if format like 'NFO|59034', extract token
        if "|" in symbol_or_token:
            parts = symbol_or_token.split("|")
            token = parts[-1]
        else:
            # digits-only -> token
            if symbol_or_token.isdigit():
                token = symbol_or_token
            else:
                # treat as trading symbol -> resolve token
                token = self.resolve_token(symbol_or_token)

        if not token:
            logger.warning("subscribe: could not resolve token for %s", symbol_or_token)
            return

        with self.lock:
            if token in self.subscribed_tokens:
                logger.debug("already subscribed token %s", token)
                return
            self.subscribed_tokens.add(token)

        # If using api.start_websocket, subscribe via api.subscribe
        try:
            if self._use_api_ws:
                # api.subscribe often expects "EXCHANGE|token" style
                subkey = f"{self.exchange}|{token}"
                logger.debug("subscribing via api.subscribe %s", subkey)
                try:
                    self.api.subscribe(subkey)
                except Exception:
                    logger.exception("api.subscribe failed for %s", subkey)
            else:
                # If no api.start_websocket available, we expect external WS to use our feed_update callback
                logger.debug("subscribe: using external websocket; token=%s", token)
        except Exception:
            logger.exception("subscribe error for token %s", token)

    def unsubscribe(self, symbol_or_token: str) -> None:
        token = None
        if "|" in symbol_or_token:
            token = symbol_or_token.split("|")[-1]
        elif symbol_or_token.isdigit():
            token = symbol_or_token
        else:
            with self.lock:
                token = self.symbol_to_token.get(symbol_or_token)
        if not token:
            logger.debug("unsubscribe: token not found for %s", symbol_or_token)
            return
        with self.lock:
            self.subscribed_tokens.discard(token)
            self.ltp_cache.pop(token, None)
        if self._use_api_ws:
            try:
                self.api.unsubscribe(f"{self.exchange}|{token}")
            except Exception:
                logger.exception("api.unsubscribe failed for %s", token)

    def get_last_price(self, symbol_or_token: str) -> Optional[Decimal]:
        # Accept either token or symbol
        token = None
        if "|" in symbol_or_token:
            token = symbol_or_token.split("|")[-1]
        elif symbol_or_token.isdigit():
            token = symbol_or_token
        else:
            with self.lock:
                token = self.symbol_to_token.get(symbol_or_token)
            if not token:
                # attempt resolve now (blocking)
                token = self.resolve_token(symbol_or_token)

        if not token:
            return None

        with self.lock:
            lp = self.ltp_cache.get(token)
            if lp is not None:
                return lp

        # If no WS data, fallback to API (get_quotes)
        try:
            quote = self.api.get_quotes(self.exchange, token)
            if quote and "data" in quote:
                lp = quote["data"].get("lp")
                if lp is not None:
                    dec = Decimal(str(lp))
                    with self.lock:
                        self.ltp_cache[token] = dec
                    return dec
        except Exception:
            logger.exception("get_last_price fallback API failed for %s", token)
        return None

    # ----------------------------
    # Callbacks used by api.start_websocket
    # api.start_websocket(order_update_callback=..., subscribe_callback=..., socket_open_callback=...)
    # We implement subscribe_callback to accept feed updates from Shoonya
    # ----------------------------
    def _feed_update_callback(self, tick_data):
        """
        Expected tick_data from Shoonya subscribe_callback. Example shapes vary but commonly include:
        {'token': '59034', 'lp': '395.15', ...} or keys like 'tk' (token) and 'lp'
        We handle a few common key names.
        """
        try:
            # Shoonya sometimes uses 'token' or 'tk' for token, 'lp' or 'lp' for last price
            token = None
            lp = None
            if isinstance(tick_data, dict):
                token = tick_data.get("token") or tick_data.get("tk") or tick_data.get("t")
                lp = tick_data.get("lp") or tick_data.get("l") or tick_data.get("lastprice")
            # normalize and store
            if token and lp is not None:
                token = str(token)
                dec = Decimal(str(lp))
                with self.lock:
                    self.ltp_cache[token] = dec
                    # If we don't have symbol mapping yet, try to fetch from api.searchscrip to map tsym
                    if token not in self.token_to_symbol:
                        try:
                            # cheap attempt to fill mapping; searchscrip could return multiple entries, keep first
                            res = self.api.searchscrip(exchange=self.exchange, searchtext="")
                            # we skip aggressive mapping here — you may provide explicit mapping if needed
                        except Exception:
                            pass
                logger.debug("feed_update token=%s lp=%s", token, dec)
        except Exception:
            logger.exception("Error in feed_update_callback")

    def _socket_open_callback(self):
        self.feed_opened = True
        logger.info("Shoonya websocket opened (feed_opened=True)")

    # ----------------------------
    # Method called to start websocket (using api.start_websocket if available)
    # ----------------------------
    def _start_api_ws(self):
        # wait briefly for login in main code to be completed (if required)
        time.sleep(0.2)
        try:
            # api.start_websocket expects callbacks; it usually returns immediately
            self.api.start_websocket(
                order_update_callback=lambda *a, **k: logger.debug("order_update %s %s", a, k),
                subscribe_callback=self._feed_update_callback,
                socket_open_callback=self._socket_open_callback
            )
            # Wait until socket is open (feed_opened)
            timeout = 10
            waited = 0
            while not self.feed_opened and waited < timeout:
                time.sleep(0.1)
                waited += 0.1
            if not self.feed_opened:
                logger.warning("WebSocket did not set feed_opened within timeout")
        except Exception:
            logger.exception("start_websocket failed (api may not support it)")

    def close(self):
        # No direct close method in many api clients; if present call it
        try:
            if hasattr(self.api, "stop_websocket"):
                self.api.stop_websocket()
        except Exception:
            logger.exception("stop_websocket failed")
        # clear local caches
        with self.lock:
            self.subscribed_tokens.clear()
            self.ltp_cache.clear()
