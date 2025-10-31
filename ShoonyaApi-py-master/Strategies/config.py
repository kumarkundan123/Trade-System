
# config.py
import json

class Config:
    def __init__(self, config_file='strategy_config.json'):
        with open(config_file, 'r') as f:
            self.config = json.load(f)
    
    # Strategy Parameters
    @property
    def supertrend_period(self):
        return self.config['strategy']['supertrend_period']
    
    @property
    def supertrend_multiplier(self):
        return self.config['strategy']['supertrend_multiplier']
    
    @property
    def flip_strategy(self):
        return self.config['strategy']['flip_strategy']
    
    @property
    def timeframe(self):
        return self.config['strategy']['timeframe']
    
    # Risk Management
    @property
    def position_size(self):
        return self.config['risk_management']['position_size']
    
    @property
    def stop_loss_pct(self):
        return self.config['risk_management']['stop_loss_pct']
    
    @property
    def target_pct(self):
        return self.config['risk_management']['target_pct']
    
    # Exchange Settings
    @property
    def active_exchange(self):
        return self.config['exchange']['active']
    
    @property
    def delta_credentials(self):
        return self.config['exchange']['delta']
    
    @property
    def kite_credentials(self):
        return self.config['exchange']['kite']
    
    @property
    def trading_symbol(self):
        return self.config['trading']['symbol']
