# src/risk/risk_manager.py
"""
Risk Manager
Handles risk limits, position sizing, and emergency stops
"""
import time
from typing import Dict, List, Optional
from datetime import datetime, timedelta

class RiskManager:
    def __init__(self, config):
        self.config = config
        
        # Risk limits
        self.max_daily_loss = config.get('risk_management.max_daily_loss', 1000)
        self.max_position_size = config.get('risk_management.max_position_size', 10)
        self.max_open_positions = config.get('risk_management.max_open_positions', 5)
        self.max_portfolio_delta = config.get('risk_management.max_portfolio_delta', 0.1)
        
        # Tracking
        self.daily_pnl = 0
        self.session_start = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
        self.emergency_stops = []
        
        # Callbacks
        self.on_emergency_stop = None
    
    def check_signal(self, signal: Dict) -> bool:
        """Check if a trading signal passes risk checks"""
        try:
            # Check position limits
            if not self._check_position_limits(signal):
                return False
            
            # Check daily loss limit
            if not self._check_daily_loss_limit():
                return False
            
            # Check portfolio delta
            if not self._check_portfolio_delta(signal):
                return False
            
            return True
            
        except Exception as e:
            print(f"❌ Error in risk check: {e}")
            return False
    
    def _check_position_limits(self, signal: Dict) -> bool:
        """Check position size and count limits"""
        try:
            quantity = signal.get('quantity', 0)
            
            # Check individual position size
            if quantity > self.max_position_size:
                print(f"⚠️ Position size {quantity} exceeds limit {self.max_position_size}")
                return False
            
            # Check total open positions (simplified - would need actual position count)
            # This would require integration with order manager
            
            return True
            
        except Exception as e:
            print(f"❌ Error checking position limits: {e}")
            return False
    
    def _check_daily_loss_limit(self) -> bool:
        """Check daily loss limit"""
        try:
            if abs(self.daily_pnl) > self.max_daily_loss:
                print(f"⚠️ Daily loss ${abs(self.daily_pnl)} exceeds limit ${self.max_daily_loss}")
                if self.on_emergency_stop:
                    self.on_emergency_stop("DAILY_LOSS_LIMIT_EXCEEDED")
                return False
            
            return True
            
        except Exception as e:
            print(f"❌ Error checking daily loss limit: {e}")
            return True
    
    def _check_portfolio_delta(self, signal: Dict) -> bool:
        """Check portfolio delta limits"""
        try:
            # This would require calculating current portfolio delta
            # and estimating the impact of the new signal
            # Simplified implementation for now
            return True
            
        except Exception as e:
            print(f"❌ Error checking portfolio delta: {e}")
            return True
    
    async def check_risk_limits(self) -> Dict:
        """Check all risk limits and return status"""
        try:
            warnings = []
            critical = False
            
            # Check daily PnL
            if abs(self.daily_pnl) > self.max_daily_loss * 0.8:
                warnings.append(f"Daily PnL approaching limit: ${self.daily_pnl}")
                
            if abs(self.daily_pnl) > self.max_daily_loss:
                critical = True
                warnings.append(f"Daily loss limit exceeded: ${self.daily_pnl}")
            
            # Check time-based limits
            current_time = datetime.now().time()
            market_close = self.config.get('risk_management.market_close_time', '15:30')
            close_time = datetime.strptime(market_close, '%H:%M').time()
            
            if current_time > close_time:
                warnings.append("Market close approaching")
            
            return {
                'ok': len(warnings) == 0 or not critical,
                'critical': critical,
                'message': '; '.join(warnings) if warnings else 'All risk checks passed'
            }
            
        except Exception as e:
            print(f"❌ Error checking risk limits: {e}")
            return {'ok': False, 'critical': True, 'message': f'Risk check error: {e}'}
    
    def update_pnl(self, pnl_change: float):
        """Update daily PnL tracking"""
        try:
            # Reset daily PnL if new day
            current_date = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
            if current_date > self.session_start:
                self.daily_pnl = 0
                self.session_start = current_date
            
            self.daily_pnl += pnl_change
            
        except Exception as e:
            print(f"❌ Error updating PnL: {e}")
    
    def add_emergency_stop(self, reason: str):
        """Add emergency stop reason"""
        self.emergency_stops.append({
            'reason': reason,
            'timestamp': datetime.now(),
            'daily_pnl': self.daily_pnl
        })
        
        if self.on_emergency_stop:
            self.on_emergency_stop(reason)
    
    def get_risk_metrics(self) -> Dict:
        """Get current risk metrics"""
        return {
            'daily_pnl': self.daily_pnl,
            'max_daily_loss': self.max_daily_loss,
            'loss_limit_usage': abs(self.daily_pnl) / self.max_daily_loss * 100,
            'emergency_stops_today': len([
                stop for stop in self.emergency_stops 
                if stop['timestamp'].date() == datetime.now().date()
            ])
        }
