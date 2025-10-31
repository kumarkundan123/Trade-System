"""
Core Trading System
Orchestrates all components of the straddle trading strategy
"""

import asyncio
import time
from typing import Dict, List, Optional
from datetime import datetime, timedelta
from ..Data.market_data_manager import MarketDataManager
from ..Data.websocket_manager import WebSocketManager

from ..options.options_chain_manager import OptionsChainManager
from ..strategy.strategy_engine import StrategyEngine
from ..execution.order_manager import OrderManager
from ..risk.risk_manager import RiskManager
from ..indicators.indicator_factory import IndicatorFactory
from ..utils.logger import get_logger


class TradingSystem:
    def __init__(self, config):
        self.config = config
        self.logger = get_logger(__name__)
        
        # Initialize components
        self.websocket_manager = WebSocketManager(config)
        self.market_data_manager = MarketDataManager(config)
        self.options_chain_manager = OptionsChainManager(config)
        self.strategy_engine = StrategyEngine(config)
        self.order_manager = OrderManager(config)
        self.risk_manager = RiskManager(config)
        self.indicator_factory = IndicatorFactory(config)
        
        # System state
        self.running = False
        self.last_heartbeat = time.time()
        self.emergency_mode = False
        
        # Setup callbacks
        self._setup_callbacks()
    
    def _setup_callbacks(self):
        """Setup callbacks between components"""
        # WebSocket callbacks
        self.websocket_manager.on_market_data = self.market_data_manager.process_market_data
        self.websocket_manager.on_order_update = self.order_manager.process_order_update
        self.websocket_manager.on_position_update = self.order_manager.process_position_update
        
        # Market data callbacks
        self.market_data_manager.on_new_candle = self._on_new_candle
        
        # Strategy callbacks
        self.strategy_engine.on_signal = self._on_trading_signal
        
        # Risk management callbacks
        self.risk_manager.on_emergency_stop = self._on_emergency_stop
    
    async def start(self):
        """Start the trading system"""
        try:
            self.logger.info("🔄 Initializing trading system components...")
            
            # Start WebSocket connection
            await self.websocket_manager.connect()
            
            # Initialize options chain
            await self.options_chain_manager.initialize()
            
            # Subscribe to market data
            await self._subscribe_to_data()
            
            # Start monitoring tasks
            self.running = True
            await asyncio.gather(
                self._heartbeat_monitor(),
                self._strategy_monitor(),
                self._risk_monitor()
            )
            
        except Exception as e:
            self.logger.error(f"❌ Failed to start trading system: {e}")
            raise
    
    async def stop(self):
        """Stop the trading system"""
        self.logger.info("🛑 Stopping trading system...")
        self.running = False
        
        # Emergency close all positions if needed
        if self.emergency_mode:
            await self.order_manager.emergency_close_all_positions()
        
        # Disconnect WebSocket
        await self.websocket_manager.disconnect()
        
        self.logger.info("✅ Trading system stopped")
    
    async def _subscribe_to_data(self):
        """Subscribe to required market data"""
        underlying = self.config.get('strategy.underlying_asset')
        
        # Subscribe to underlying asset candlesticks for VWAP
        await self.websocket_manager.subscribe_candlesticks(f"{underlying}USD", "15m")
        
        # Subscribe to options chain
        options = await self.options_chain_manager.get_active_options()
        for option in options:
            await self.websocket_manager.subscribe_ticker(option['symbol'])
    
    async def _on_new_candle(self, symbol: str, candle: Dict):
        """Handle new candlestick data"""
        try:
            # Calculate indicators
            indicators = self.indicator_factory.calculate_all(symbol, candle)
            
            # Update strategy with new data
            await self.strategy_engine.process_candle(symbol, candle, indicators)
            
            # Update heartbeat
            self.last_heartbeat = time.time()
            
        except Exception as e:
            self.logger.error(f"❌ Error processing candle: {e}")
    
    async def _on_trading_signal(self, signal: Dict):
        """Handle trading signals from strategy"""
        try:
            self.logger.info(f"📊 Trading signal received: {signal}")
            
            # Check risk limits
            if not self.risk_manager.check_signal(signal):
                self.logger.warning("⚠️ Signal rejected by risk manager")
                return
            
            # Execute the signal
            await self.order_manager.execute_signal(signal)
            
        except Exception as e:
            self.logger.error(f"❌ Error executing signal: {e}")
    
    async def _on_emergency_stop(self, reason: str):
        """Handle emergency stop"""
        self.logger.critical(f"🚨 EMERGENCY STOP: {reason}")
        self.emergency_mode = True
        await self.order_manager.emergency_close_all_positions()
    
    async def _heartbeat_monitor(self):
        """Monitor system heartbeat"""
        while self.running:
            try:
                current_time = time.time()
                time_since_heartbeat = current_time - self.last_heartbeat
                
                # Check if we haven't received data for too long
                timeout = self.config.get('risk_management.api_failure_timeout', 30)
                if time_since_heartbeat > timeout:
                    self.logger.error(f"💔 Heartbeat timeout: {time_since_heartbeat}s")
                    await self._on_emergency_stop("API_HEARTBEAT_TIMEOUT")
                
                await asyncio.sleep(5)  # Check every 5 seconds
                
            except Exception as e:
                self.logger.error(f"❌ Heartbeat monitor error: {e}")
                await asyncio.sleep(5)
    
    async def _strategy_monitor(self):
        """Monitor strategy performance"""
        while self.running:
            try:
                # Log strategy status every minute
                await asyncio.sleep(60)
                
                positions = await self.order_manager.get_current_positions()
                pnl = sum(pos.get('unrealized_pnl', 0) for pos in positions)
                
                self.logger.info(f"📈 Strategy Status - Positions: {len(positions)}, PnL: ${pnl:.2f}")
                
            except Exception as e:
                self.logger.error(f"❌ Strategy monitor error: {e}")
                await asyncio.sleep(60)
    
    async def _risk_monitor(self):
        """Monitor risk metrics"""
        while self.running:
            try:
                # Check risk limits every 30 seconds
                await asyncio.sleep(30)
                
                risk_status = await self.risk_manager.check_risk_limits()
                if not risk_status['ok']:
                    self.logger.warning(f"⚠️ Risk warning: {risk_status['message']}")
                    
                    if risk_status['critical']:
                        await self._on_emergency_stop(risk_status['message'])
                
            except Exception as e:
                self.logger.error(f"❌ Risk monitor error: {e}")
                await asyncio.sleep(30)
