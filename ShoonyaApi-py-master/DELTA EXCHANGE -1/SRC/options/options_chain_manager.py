# src/options/options_chain_manager.py
"""
Options Chain Manager
Handles options chain data and selection for straddle strategies
"""
import asyncio
from typing import Dict, List, Optional
from datetime import datetime, timedelta
import requests
import time

class OptionsChainManager:
    def __init__(self, config):
        self.config = config
        self.base_url = config.get('api.base_url', 'https://api.india.delta.exchange')
        self.api_key = config.get('api.key')
        self.api_secret = config.get('api.secret')
        
        # Options data
        self.options_chain = {}
        self.active_options = []
        self.last_update = 0
        
        # Strategy parameters
        self.underlying = config.get('strategy.underlying_asset', 'BTC')
        self.min_dte = config.get('strategy.min_days_to_expiry', 7)
        self.max_dte = config.get('strategy.max_days_to_expiry', 30)
        
    async def initialize(self):
        """Initialize options chain data"""
        try:
            await self.update_options_chain()
            print(f"✅ Options chain initialized with {len(self.active_options)} options")
        except Exception as e:
            print(f"❌ Failed to initialize options chain: {e}")
            raise
    
    async def update_options_chain(self):
        """Update options chain data"""
        try:
            # Get all products
            response = requests.get(f"{self.base_url}/v2/products")
            if response.status_code != 200:
                raise Exception(f"Failed to fetch products: {response.status_code}")
            
            products = response.json()['result']
            
            # Filter options for our underlying
            options = []
            current_time = datetime.now()
            
            for product in products:
                if (product.get('product_type') == 'call_options' or 
                    product.get('product_type') == 'put_options'):
                    
                    # Check if it's for our underlying
                    if product.get('underlying_asset', {}).get('symbol') == self.underlying:
                        
                        # Check expiry date
                        settlement_time = product.get('settlement_time')
                        if settlement_time:
                            expiry = datetime.fromtimestamp(settlement_time / 1000000)
                            days_to_expiry = (expiry - current_time).days
                            
                            if self.min_dte <= days_to_expiry <= self.max_dte:
                                options.append({
                                    'symbol': product['symbol'],
                                    'product_id': product['id'],
                                    'strike_price': product.get('strike_price', '0'),
                                    'option_type': product['product_type'],
                                    'expiry': expiry,
                                    'days_to_expiry': days_to_expiry,
                                    'tick_size': product.get('tick_size', '0.1'),
                                    'contract_value': product.get('contract_value', '1')
                                })
            
            self.active_options = options
            self.last_update = time.time()
            
        except Exception as e:
            print(f"❌ Error updating options chain: {e}")
            raise
    
    async def get_active_options(self) -> List[Dict]:
        """Get currently active options"""
        # Update if data is stale (older than 1 hour)
        if time.time() - self.last_update > 3600:
            await self.update_options_chain()
        
        return self.active_options
    
    async def find_atm_straddle(self, spot_price: float) -> Optional[Dict]:
        """Find ATM straddle options"""
        try:
            if not self.active_options:
                await self.update_options_chain()
            
            # Group options by expiry and strike
            options_by_strike = {}
            
            for option in self.active_options:
                strike = float(option['strike_price'])
                expiry = option['expiry']
                
                key = f"{strike}_{expiry}"
                if key not in options_by_strike:
                    options_by_strike[key] = {'call': None, 'put': None, 'strike': strike}
                
                if option['option_type'] == 'call_options':
                    options_by_strike[key]['call'] = option
                else:
                    options_by_strike[key]['put'] = option
            
            # Find closest to ATM with both call and put
            best_straddle = None
            min_distance = float('inf')
            
            for key, straddle in options_by_strike.items():
                if straddle['call'] and straddle['put']:
                    distance = abs(straddle['strike'] - spot_price)
                    if distance < min_distance:
                        min_distance = distance
                        best_straddle = straddle
            
            return best_straddle
            
        except Exception as e:
            print(f"❌ Error finding ATM straddle: {e}")
            return None
    
    async def get_option_greeks(self, symbol: str) -> Optional[Dict]:
        """Get option Greeks for a symbol"""
        try:
            response = requests.get(f"{self.base_url}/v2/products/{symbol}")
            if response.status_code == 200:
                product = response.json()['result']
                return {
                    'delta': product.get('delta', 0),
                    'gamma': product.get('gamma', 0),
                    'theta': product.get('theta', 0),
                    'vega': product.get('vega', 0),
                    'implied_volatility': product.get('implied_volatility', 0)
                }
        except Exception as e:
            print(f"❌ Error getting Greeks for {symbol}: {e}")
        
        return None
