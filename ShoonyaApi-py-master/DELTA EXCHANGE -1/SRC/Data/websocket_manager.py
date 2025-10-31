"""
WebSocket Manager
Handles real-time data streaming from Delta Exchange
"""

import json
import asyncio
import websocket
import threading
import time
import hashlib
import hmac
from typing import Callable, Optional, Dict, Any

from ..utils.logger import get_logger

class WebSocketManager:
    def __init__(self, config):
        self.config = config
        self.logger = get_logger(__name__)
        
        # WebSocket connection
        self.ws = None
        self.connected = False
        self.authenticated = False
        
        # Callbacks
        self.on_market_data: Optional[Callable] = None
        self.on_order_update: Optional[Callable] = None
        self.on_position_update: Optional[Callable] = None
        
        # Connection management
        self.reconnect_attempts = 0
        self.max_reconnect_attempts = 5
        self.reconnect_delay = 5
        
        # API credentials
        self.api_key = self.config.get('credentials.api_key')
        self.api_secret = self.config.get('credentials.api_secret')
        
        # WebSocket URL
        if self.config.get('api.use_testnet'):
            self.ws_url = self.config.get('api.testnet_websocket_url')
        else:
            self.ws_url = self.config.get('api.websocket_url')
    
    async def connect(self):
        """Connect to WebSocket"""
        try:
            self.logger.info(f"🔌 Connecting to WebSocket: {self.ws_url}")
            
            # Create WebSocket connection
            self.ws = websocket.WebSocketApp(
                self.ws_url,
                on_message=self._on_message,
                on_error=self._on_error,
                on_close=self._on_close,
                on_open=self._on_open
            )
            
            # Start WebSocket in a separate thread
            self.ws_thread = threading.Thread(target=self.ws.run_forever)
            self.ws_thread.daemon = True
            self.ws_thread.start()
            
            # Wait for connection
            timeout = 10
            start_time = time.time()
            while not self.connected and (time.time() - start_time) < timeout:
                await asyncio.sleep(0.1)
            
            if not self.connected:
                raise Exception("WebSocket connection timeout")
            
            self.logger.info("✅ WebSocket connected successfully")
            
        except Exception as e:
            self.logger.error(f"❌ WebSocket connection failed: {e}")
            raise
    
    async def disconnect(self):
        """Disconnect from WebSocket"""
        if self.ws:
            self.ws.close()
            self.connected = False
            self.authenticated = False
            self.logger.info("🔌 WebSocket disconnected")
    
    def _on_open(self, ws):
        """Handle WebSocket open"""
        self.logger.info("🔓 WebSocket opened")
        self.connected = True
        self.reconnect_attempts = 0
        
        # Authenticate
        self._authenticate()
    
    def _on_message(self, ws, message):
        """Handle WebSocket message"""
        try:
            data = json.loads(message)
            asyncio.create_task(self._process_message(data))
            
        except Exception as e:
            self.logger.error(f"❌ Error processing WebSocket message: {e}")
    
    def _on_error(self, ws, error):
        """Handle WebSocket error"""
        self.logger.error(f"❌ WebSocket error: {error}")
    
    def _on_close(self, ws, close_status_code, close_msg):
        """Handle WebSocket close"""
        self.logger.warning(f"🔒 WebSocket closed: {close_status_code} - {close_msg}")
        self.connected = False
        self.authenticated = False
        
        # Attempt reconnection
        if self.reconnect_attempts < self.max_reconnect_attempts:
            self.reconnect_attempts += 1
            self.logger.info(f"🔄 Reconnecting... (attempt {self.reconnect_attempts})")
            time.sleep(self.reconnect_delay)
            asyncio.create_task(self.connect())
    
    def _authenticate(self):
        """Authenticate WebSocket connection"""
        try:
            method = 'GET'
            timestamp = str(int(time.time()))
            path = '/live'
            signature_data = method + timestamp + path
            signature = self._generate_signature(self.api_secret, signature_data)
            
            auth_message = {
                "type": "auth",
                "payload": {
                    "api-key": self.api_key,
                    "signature": signature,
                    "timestamp": timestamp
                }
            }
            
            self.ws.send(json.dumps(auth_message))
            self.logger.info("🔐 Authentication sent")
            
        except Exception as e:
            self.logger.error(f"❌ Authentication failed: {e}")
    
    def _generate_signature(self, secret: str, message: str) -> str:
        """Generate HMAC signature"""
        message_bytes = bytes(message, 'utf-8')
        secret_bytes = bytes(secret, 'utf-8')
        hash_obj = hmac.new(secret_bytes, message_bytes, hashlib.sha256)
        return hash_obj.hexdigest()
    
    async def _process_message(self, data: Dict[str, Any]):
        """Process incoming WebSocket message"""
        try:
            message_type = data.get('type')
            
            if message_type == 'success' and data.get('message') == 'Authenticated':
                self.authenticated = True
                self.logger.info("✅ WebSocket authenticated")
                await self._subscribe_to_channels()
                
            elif message_type == 'candlestick_15m':
                if self.on_market_data:
                    await self.on_market_data(data)
                    
            elif message_type == 'v2/ticker':
                if self.on_market_data:
                    await self.on_market_data(data)
                    
            elif message_type == 'orders':
                if self.on_order_update:
                    await self.on_order_update(data)
                    
            elif message_type == 'positions':
                if self.on_position_update:
                    await self.on_position_update(data)
            
        except Exception as e:
            self.logger.error(f"❌ Error processing message: {e}")
    
    async def _subscribe_to_channels(self):
        """Subscribe to required channels after authentication"""
        try:
            # Subscribe to orders and positions for all symbols
            await self._subscribe("orders", ["all"])
            await self._subscribe("positions", ["all"])
            
            self.logger.info("📡 Subscribed to order and position updates")
            
        except Exception as e:
            self.logger.error(f"❌ Subscription failed: {e}")
    
    async def _subscribe(self, channel: str, symbols: list):
        """Subscribe to a WebSocket channel"""
        message = {
            "type": "subscribe",
            "payload": {
                "channels": [
                    {
                        "name": channel,
                        "symbols": symbols
                    }
                ]
            }
        }
        
        if self.ws and self.connected:
            self.ws.send(json.dumps(message))
    
    async def subscribe_candlesticks(self, symbol: str, timeframe: str):
        """Subscribe to candlestick data"""
        channel = f"candlestick_{timeframe}"
        await self._subscribe(channel, [symbol])
        self.logger.info(f"📊 Subscribed to {symbol} {timeframe} candlesticks")
    
    async def subscribe_ticker(self, symbol: str):
        """Subscribe to ticker data"""
        await self._subscribe("v2/ticker", [symbol])
        self.logger.info(f"📈 Subscribed to {symbol} ticker")
