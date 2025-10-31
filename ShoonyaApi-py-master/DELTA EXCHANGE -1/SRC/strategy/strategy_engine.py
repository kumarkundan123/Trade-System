"""
Strategy Engine
Implements VWAP-based straddle trading logic
"""

from typing import Dict, List, Optional, Callable
from datetime import datetime

from ..utils.logger import get_logger

class StrategyEngine:
    def __init__(self, config):
        self.config = config
        self.logger = get_logger(__name__)
        
        # Strategy parameters
        self.entry_threshold = config.get('strategy.entry_threshold_below_vwap', 0.02)
        self.exit_threshold = config.get('strategy.exit_threshold_above_vwap', 0.01)
        self.max_positions = config.get('strategy.max_positions', 2)
        self.position_size = config.get('strategy.position_size', 1)
        
        # State tracking
        self.active_positions = {}
        self.last_signals = {}
        
        # Callbacks
        self.on_signal: Optional[Callable] = None
    
    async def process_candle(self, symbol: str, candle: Dict, indicators: Dict):
        """Process new candle and generate signals"""
        try:
            # Only process underlying asset for now
            underlying = self.config.get('strategy.underlying_asset')
            if symbol != f"{underlying}USD":
                return
            
            current_price = candle['close']
            vwap = candle['vwap']
            
            if vwap == 0:
                return  # Skip if VWAP not available
            
            # Calculate price deviation from VWAP
            price_deviation = (current_price - vwap) / vwap
            
            self.logger.debug(f"📊 {symbol}: Price={current_price:.2f}, VWAP={vwap:.2f}, Deviation={price_deviation:.4f}")
            
            # Check for entry signal (price below VWAP)
            if price_deviation < -self.entry_threshold:
                await self._check_entry_signal(symbol, current_price, vwap, indicators)
            
            # Check for exit signal (price above VWAP)
            elif price_deviation > self.exit_threshold:
                await self._check_exit_signal(symbol, current_price, vwap, indicators)
            
        except Exception as e:
            self.logger.error(f"❌ Error processing candle in strategy: {e}")
    
    async def _check_entry_signal(self, symbol: str, price: float, vwap: float, indicators: Dict):
        """Check for straddle entry signal"""
        try:
            # Check if we already have maximum positions
            if len(self.active_positions) >= self.max_positions:
                self.logger.debug("⚠️ Maximum positions reached, skipping entry")
                return
            
            # Check additional indicators if enabled
            if not self._check_entry_conditions(indicators):
                self.logger.debug("⚠️ Additional indicators not favorable for entry")
                return
            
            # Generate entry signal
            signal = {
                'type': 'ENTER_STRADDLE',
                'symbol': symbol,
                'price': price,
                'vwap': vwap,
                'size': self.position_size,
                'timestamp': datetime.now().isoformat(),
                'reason': f'Price {price:.2f} below VWAP {vwap:.2f}'
            }
            
            self.logger.info(f"🎯 Entry signal generated: {signal['reason']}")
            
            if self.on_signal:
                await self.on_signal(signal)
            
        except Exception as e:
            self.logger.error(f"❌ Error checking entry signal: {e}")
    
    async def _check_exit_signal(self, symbol: str, price: float, vwap: float, indicators: Dict):
        """Check for straddle exit signal"""
        try:
            # Check if we have any positions to exit
            if not self.active_positions:
                return
            
            # Check additional indicators if enabled
            if not self._check_exit_conditions(indicators):
                self.logger.debug("⚠️ Additional indicators not favorable for exit")
                return
            
            # Generate exit signal for all positions
            signal = {
                'type': 'EXIT_STRADDLE',
                'symbol': symbol,
                'price': price,
                'vwap': vwap,
                'timestamp': datetime.now().isoformat(),
                'reason': f'Price {price:.2f} above VWAP {vwap:.2f}'
            }
            
            self.logger.info
