"""
Market Data Manager
Processes market data and calculates VWAP
"""

import pandas as pd
import numpy as np
from typing import Dict, List, Optional, Callable
from collections import defaultdict, deque

from ..utils.logger import get_logger

class MarketDataManager:
    def __init__(self, config):
        self.config = config
        self.logger = get_logger(__name__)
        
        # Data storage
        self.candles = defaultdict(deque)  # symbol -> deque of candles
        self.tickers = {}  # symbol -> latest ticker data
        
        # VWAP calculation
        self.vwap_periods = config.get('strategy.vwap_periods', 20)
        self.vwap_data = defaultdict(lambda: {'prices': deque(), 'volumes': deque(), 'vwap': 0})
        
        # Callbacks
        self.on_new_candle: Optional[Callable] = None
        
        # Timeframe
        self.timeframe_minutes = config.get('strategy.timeframe_minutes', 15)
    
    async def process_market_data(self, data: Dict):
        """Process incoming market data"""
        try:
            message_type = data.get('type')
            symbol = data.get('symbol')
            
            if message_type == f'candlestick_{self.timeframe_minutes}m':
                await self._process_candlestick(symbol, data)
            elif message_type == 'v2/ticker':
                await self._process_ticker(symbol, data)
                
        except Exception as e:
            self.logger.error(f"❌ Error processing market data: {e}")
    
    async def _process_candlestick(self, symbol: str, data: Dict):
        """Process candlestick data"""
        try:
            candle = {
                'timestamp': data.get('timestamp'),
                'open': float(data.get('open', 0)),
                'high': float(data.get('high', 0)),
                'low': float(data.get('low', 0)),
                'close': float(data.get('close', 0)),
                'volume': float(data.get('volume', 0))
            }
            
            # Store candle
            self.candles[symbol].append(candle)
            
            # Keep only required number of candles
            max_candles = max(100, self.vwap_periods * 2)  # Keep extra for indicators
            if len(self.candles[symbol]) > max_candles:
                self.candles[symbol].popleft()
            
            # Calculate VWAP
            vwap = self._calculate_vwap(symbol, candle)
            candle['vwap'] = vwap
            
            # Notify callback
            if self.on_new_candle:
                await self.on_new_candle(symbol, candle)
            
            self.logger.debug(f"📊 New candle for {symbol}: Close={candle['close']}, VWAP={vwap:.2f}")
            
        except Exception as e:
            self.logger.error(f"❌ Error processing candlestick: {e}")
    
    async def _process_ticker(self, symbol: str, data: Dict):
        """Process ticker data"""
        try:
            ticker = {
                'symbol': symbol,
                'price': float(data.get('price', 0)),
                'bid': float(data.get('best_bid', 0)),
                'ask': float(data.get('best_ask', 0)),
                'volume': float(data.get('volume', 0)),
                'timestamp': data.get('timestamp')
            }
            
            self.tickers[symbol] = ticker
            
        except Exception as e:
            self.logger.error(f"❌ Error processing ticker: {e}")
    
    def _calculate_vwap(self, symbol: str, candle: Dict) -> float:
        """Calculate Volume Weighted Average Price"""
        try:
            vwap_info = self.vwap_data[symbol]
            
            # Typical price (HLC/3)
            typical_price = (candle['high'] + candle['low'] + candle['close']) / 3
            volume = candle['volume']
            
            # Add to deques
            vwap_info['prices'].append(typical_price * volume)
            vwap_info['volumes'].append(volume)
            
            # Keep only required periods
            if len(vwap_info['prices']) > self.vwap_periods:
                vwap_info['prices'].popleft()
                vwap_info['volumes'].popleft()
            
            # Calculate VWAP
            total_price_volume = sum(vwap_info['prices'])
            total_volume = sum(vwap_info['volumes'])
            
            if total_volume > 0:
                vwap = total_price_volume / total_volume
                vwap_info['vwap'] = vwap
                return vwap
            else:
                return typical_price
                
        except Exception as e:
            self.logger.error(f"❌ Error calculating VWAP: {e}")
            return 0.0
    
    def get_candles(self, symbol: str, count: int = None) -> List[Dict]:
        """Get historical candles for a symbol"""
        candles = list(self.candles[symbol])
        if count:
            return candles[-count:]
        return candles
    
    def get_latest_price(self, symbol: str) -> float:
        """Get latest price for a symbol"""
        ticker = self.tickers.get(symbol)
        if ticker:
            return ticker['price']
        
        # Fallback to latest candle close
        candles = self.candles.get(symbol)
        if candles:
            return candles[-1]['close']
        
        return 0.0
    
    def get_vwap(self, symbol: str) -> float:
        """Get current VWAP for a symbol"""
        return self.vwap_data[symbol]['vwap']
    
    def get_bid_ask(self, symbol: str) -> tuple:
        """Get bid/ask prices"""
        ticker = self.tickers.get(symbol)
        if ticker:
            return ticker['bid'], ticker['ask']
        return 0.0, 0.0
