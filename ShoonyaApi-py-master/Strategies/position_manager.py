# position_manager.py
import logging
from typing import Optional, Dict, Any
from datetime import datetime

class PositionManager:
    def __init__(self, exchange_adapter, config):
        self.exchange = exchange_adapter
        self.config = config
        self.current_position = None
        self.entry_price = None
        self.stop_loss = None
        self.target = None
        self.logger = logging.getLogger(__name__)
    
    def has_open_position(self) -> bool:
        """Check if there's an open position"""
        try:
            positions = self.exchange.get_positions()
            if 'error' in positions:
                self.logger.error(f"Error getting positions: {positions['error']}")
                return False
            
            # Check for open positions in the trading symbol
            symbol = self.config.trading_symbol
            
            # Implementation depends on exchange response format
            # This is a simplified version - you'll need to adapt based on actual response
            if isinstance(positions, dict) and 'result' in positions:
                for position in positions['result']:
                    if position.get('symbol') == symbol and position.get('size', 0) != 0:
                        self.current_position = position
                        return True
            
            return False
        except Exception as e:
            self.logger.error(f"Error checking positions: {e}")
            return False
    
    def open_position(self, signal: str, current_price: float) -> bool:
        """Open a new position"""
        try:
            # Cancel any existing orders first
            self.exchange.cancel_all_orders(self.config.trading_symbol)
            
            # Calculate position size
            quantity = self.config.position_size
            
            # Place order
            order_result = self.exchange.place_order(
                symbol=self.config.trading_symbol,
                side=signal.lower(),
                quantity=quantity,
                order_type='market'
            )
            
            if 'error' in order_result:
                self.logger.error(f"Error placing order: {order_result['error']}")
                return False
            
            # Set position details
            self.entry_price = current_price
            self.current_position = {
                'side': signal,
                'quantity': quantity,
                'entry_price': current_price,
                'timestamp': datetime.now()
            }
            
            # Calculate stop loss and target
            from supertrend_strategy import SupertrendStrategy
            strategy = SupertrendStrategy()
            self.stop_loss, self.target = strategy.calculate_stop_loss_target(
                current_price, signal, 
                self.config.stop_loss_pct, 
                self.config.target_pct
            )
            
            self.logger.info(f"Position opened: {signal} at {current_price}, SL: {self.stop_loss}, Target: {self.target}")
            return True
            
        except Exception as e:
            self.logger.error(f"Error opening position: {e}")
            return False
    
    def close_position(self, reason: str = "Signal") -> bool:
        """Close current position"""
        try:
            if not self.current_position:
                return True
            
            # Determine opposite side
            opposite_side = 'sell' if self.current_position['side'].lower() == 'buy' else 'buy'
            
            # Place closing order
            order_result = self.exchange.place_order(
                symbol=self.config.trading_symbol,
                side=opposite_side,
                quantity=self.current_position['quantity'],
                order_type='market'
            )
            
            if 'error' in order_result:
                self.logger.error(f"Error closing position: {order_result['error']}")
                return False
            
            self.logger.info(f"Position closed: {reason}")
            
            # Reset position details
            self.current_position = None
            self.entry_price = None
            self.stop_loss = None
            self.target = None
            
            return True
            
        except Exception as e:
            self.logger.error(f"Error closing position: {e}")
            return False
    
    def check_exit_conditions(self, current_price: float) -> bool:
        """Check if position should be closed based on SL/Target"""
        if not self.current_position:
            return False
        
        side = self.current_position['side'].lower()
        
        if side == 'buy':
            if current_price <= self.stop_loss:
                self.close_position("Stop Loss Hit")
                return True
            elif current_price >= self.target:
                self.close_position("Target Hit")
                return True
        else:  # sell
            if current_price >= self.stop_loss:
                self.close_position("Stop Loss Hit")
                return True
            elif current_price <= self.target:
                self.close_position("Target Hit")
                return True
        
        return False
