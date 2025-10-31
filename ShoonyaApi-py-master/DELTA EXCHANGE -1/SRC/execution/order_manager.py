# src/execution/order_manager.py
"""
Order Manager - Corrected Version
Handles order execution with proper limit order retry logic and VWAP-based exit conditions
"""
import asyncio
import hashlib
import hmac
import requests
import time
from typing import Dict, List, Optional, Tuple
from datetime import datetime

class OrderManager:
    def __init__(self, config):
        self.config = config
        self.base_url = config.get('api.base_url', 'https://api.india.delta.exchange')
        self.api_key = config.get('api.key')
        self.api_secret = config.get('api.secret')
        
        # Order tracking
        self.active_orders = {}
        self.positions = {}
        self.order_history = []
        
        # Order settings
        self.default_order_type = config.get('execution.default_order_type', 'limit_order')
        self.price_update_interval = config.get('execution.price_update_interval', 30)  # seconds
        self.max_retry_attempts = config.get('execution.max_retry_attempts', 10)
        
        # VWAP reference (will be updated by market data manager)
        self.current_vwap = None
        
    def _generate_signature(self, secret: str, message: str) -> str:
        """Generate API signature"""
        message = bytes(message, 'utf-8')
        secret = bytes(secret, 'utf-8')
        hash = hmac.new(secret, message, hashlib.sha256)
        return hash.hexdigest()
    
    def _make_authenticated_request(self, method: str, path: str, payload: str = '', params: Dict = None) -> requests.Response:
        """Make authenticated API request"""
        timestamp = str(int(time.time()))
        query_string = '&'.join([f"{k}={v}" for k, v in (params or {}).items()])
        if query_string:
            query_string = '?' + query_string
        
        signature_data = method + timestamp + path + query_string + payload
        signature = self._generate_signature(self.api_secret, signature_data)
        
        headers = {
            'api-key': self.api_key,
            'timestamp': timestamp,
            'signature': signature,
            'User-Agent': 'python-trading-bot',
            'Content-Type': 'application/json'
        }
        
        url = f"{self.base_url}{path}"
        return requests.request(method, url, data=payload, params=params, headers=headers, timeout=(3, 27))
    
    def update_vwap(self, vwap_price: float):
        """Update current VWAP price from market data"""
        self.current_vwap = vwap_price
        print(f"📊 VWAP updated: ${vwap_price:.2f}")
    
    async def execute_signal(self, signal: Dict):
        """Execute a trading signal"""
        try:
            print(f"🔄 Executing signal: {signal}")
            
            if signal['action'] == 'SELL_STRADDLE':
                await self._execute_straddle_sell_with_vwap_check(signal)
            elif signal['action'] == 'CLOSE_STRADDLE':
                await self._execute_straddle_close(signal)
            else:
                print(f"⚠️ Unknown signal action: {signal['action']}")
                
        except Exception as e:
            print(f"❌ Error executing signal: {e}")
            raise
    
    async def _execute_straddle_sell_with_vwap_check(self, signal: Dict):
        """Execute straddle sell with VWAP-based exit condition and limit order retries"""
        try:
            call_option = signal['call_option']
            put_option = signal['put_option']
            quantity = signal['quantity']
            
            if not self.current_vwap:
                print("⚠️ VWAP not available, cannot execute straddle sell")
                return
            
            print(f"🎯 Starting straddle sell with VWAP exit condition: ${self.current_vwap:.2f}")
            
            # Start the limit order retry process
            success = await self._execute_straddle_with_retries(
                call_option, put_option, quantity, self.current_vwap
            )
            
            if success:
                print("✅ Straddle sell completed successfully")
            else:
                print("❌ Straddle sell failed after all retry attempts")
                
        except Exception as e:
            print(f"❌ Error in straddle sell with VWAP check: {e}")
            raise
    
    async def _execute_straddle_with_retries(self, call_option: Dict, put_option: Dict, 
                                           quantity: int, vwap_threshold: float) -> bool:
        """Execute straddle with limit order retries until VWAP condition is met"""
        
        attempt = 0
        call_order_id = None
        put_order_id = None
        
        while attempt < self.max_retry_attempts:
            try:
                attempt += 1
                print(f"🔄 Attempt {attempt}/{self.max_retry_attempts}")
                
                # Get current best bid prices
                call_price = await self._get_best_bid_price(call_option['symbol'])
                put_price = await self._get_best_bid_price(put_option['symbol'])
                
                if not call_price or not put_price:
                    print("⚠️ Could not get current market prices, waiting...")
                    await asyncio.sleep(5)
                    continue
                
                combined_premium = call_price + put_price
                print(f"📊 Current combined premium: ${combined_premium:.2f}, VWAP: ${vwap_threshold:.2f}")
                
                # Check VWAP exit condition
                if combined_premium >= vwap_threshold:
                    print(f"⏳ Combined premium ${combined_premium:.2f} still above VWAP ${vwap_threshold:.2f}")
                    print(f"⏰ Waiting {self.price_update_interval} seconds before next attempt...")
                    await asyncio.sleep(self.price_update_interval)
                    continue
                
                print(f"✅ VWAP condition met! Combined premium ${combined_premium:.2f} < VWAP ${vwap_threshold:.2f}")
                
                # Cancel any existing orders from previous attempts
                if call_order_id:
                    await self._cancel_order(call_order_id)
                if put_order_id:
                    await self._cancel_order(put_order_id)
                
                # Place new limit orders at current best bid prices
                call_order = await self._place_limit_order(call_option, 'sell', quantity, call_price)
                put_order = await self._place_limit_order(put_option, 'sell', quantity, put_price)
                
                if not call_order or not put_order:
                    print("❌ Failed to place orders, retrying...")
                    continue
                
                call_order_id = call_order['id']
                put_order_id = put_order['id']
                
                # Monitor orders for execution
                execution_result = await self._monitor_straddle_execution(
                    call_order_id, put_order_id, self.price_update_interval
                )
                
                if execution_result['both_filled']:
                    print("🎉 Both straddle legs executed successfully!")
                    return True
                elif execution_result['partial_fill']:
                    print("⚠️ Partial fill detected, handling...")
                    # Handle partial fills - cancel unfilled and retry
                    await self._handle_partial_fills(execution_result)
                else:
                    print("⏰ Orders not filled, will retry with updated prices...")
                
            except Exception as e:
                print(f"❌ Error in attempt {attempt}: {e}")
                await asyncio.sleep(5)
        
        print(f"❌ Failed to execute straddle after {self.max_retry_attempts} attempts")
        
        # Clean up any remaining orders
        if call_order_id:
            await self._cancel_order(call_order_id)
        if put_order_id:
            await self._cancel_order(put_order_id)
        
        return False
    
    async def _monitor_straddle_execution(self, call_order_id: int, put_order_id: int, 
                                        timeout_seconds: int) -> Dict:
        """Monitor both straddle orders for execution"""
        start_time = time.time()
        
        while time.time() - start_time < timeout_seconds:
            try:
                # Check both order statuses
                call_status = await self._get_order_status(call_order_id)
                put_status = await self._get_order_status(put_order_id)
                
                if not call_status or not put_status:
                    await asyncio.sleep(2)
                    continue
                
                call_filled = call_status['state'] in ['closed']
                put_filled = put_status['state'] in ['closed']
                
                if call_filled and put_filled:
                    return {
                        'both_filled': True,
                        'partial_fill': False,
                        'call_status': call_status,
                        'put_status': put_status
                    }
                elif call_filled or put_filled:
                    return {
                        'both_filled': False,
                        'partial_fill': True,
                        'call_status': call_status,
                        'put_status': put_status,
                        'call_filled': call_filled,
                        'put_filled': put_filled
                    }
                
                await asyncio.sleep(2)
                
            except Exception as e:
                print(f"❌ Error monitoring execution: {e}")
                await asyncio.sleep(2)
        
        # Timeout reached
        call_status = await self._get_order_status(call_order_id)
        put_status = await self._get_order_status(put_order_id)
        
        return {
            'both_filled': False,
            'partial_fill': False,
            'call_status': call_status,
            'put_status': put_status,
            'timeout': True
        }
    
    async def _handle_partial_fills(self, execution_result: Dict):
        """Handle partial fills in straddle execution"""
        try:
            call_status = execution_result['call_status']
            put_status = execution_result['put_status']
            call_filled = execution_result.get('call_filled', False)
            put_filled = execution_result.get('put_filled', False)
            
            if call_filled and not put_filled:
                print("⚠️ Call filled but put not filled - cancelling put order")
                await self._cancel_order(put_status['id'])
                
                # Could implement logic to place market order for put to complete straddle
                # or leave as partial execution based on strategy requirements
                
            elif put_filled and not call_filled:
                print("⚠️ Put filled but call not filled - cancelling call order")
                await self._cancel_order(call_status['id'])
                
                # Could implement logic to place market order for call to complete straddle
                # or leave as partial execution based on strategy requirements
            
        except Exception as e:
            print(f"❌ Error handling partial fills: {e}")
    
    async def _place_limit_order(self, option: Dict, side: str, quantity: int, price: float) -> Optional[Dict]:
        """Place a limit order"""
        try:
            payload = {
                "product_id": option['product_id'],
                "size": quantity,
                "side": side,
                "order_type": "limit_order",
                "limit_price": str(price),
                "time_in_force": "gtc"
            }
            
            response = self._make_authenticated_request('POST', '/v2/orders', str(payload).replace("'", '"'))
            
            if response.status_code == 200:
                order = response.json()['result']
                self.active_orders[order['id']] = {
                    **order,
                    'placed_at': time.time(),
                    'option_symbol': option['symbol']
                }
                print(f"✅ Limit order placed: {option['symbol']} {side} {quantity} @ ${price:.2f}")
                return order
            else:
                print(f"❌ Order placement failed: {response.text}")
                return None
                
        except Exception as e:
            print(f"❌ Error placing limit order: {e}")
            return None
    
    async def _get_best_bid_price(self, symbol: str) -> Optional[float]:
        """Get best bid price for a symbol"""
        try:
            response = requests.get(f"{self.base_url}/v2/tickers/{symbol}")
            if response.status_code == 200:
                ticker = response.json()['result']
                best_bid = ticker.get('quotes', {}).get('best_bid')
                if best_bid:
                    price = float(best_bid)
                    print(f"📊 Best bid for {symbol}: ${price:.2f}")
                    return price
        except Exception as e:
            print(f"❌ Error getting best bid for {symbol}: {e}")
        return None
    
    async def _get_order_status(self, order_id: int) -> Optional[Dict]:
        """Get current order status"""
        try:
            response = self._make_authenticated_request('GET', f'/v2/orders/{order_id}')
            if response.status_code == 200:
                return response.json()['result']
        except Exception as e:
            print(f"❌ Error getting order status: {e}")
        return None
    
    async def _cancel_order(self, order_id: int):
        """Cancel an order"""
        try:
            response = self._make_authenticated_request('DELETE', f'/v2/orders/{order_id}')
            if response.status_code == 200:
                print(f"✅ Order {order_id} cancelled")
                if order_id in self.active_orders:
                    del self.active_orders[order_id]
            else:
                print(f"⚠️ Failed to cancel order {order_id}: {response.text}")
        except Exception as e:
            print(f"❌ Error cancelling order {order_id}: {e}")
    
    async def get_current_positions(self) -> List[Dict]:
        """Get current positions"""
        try:
            response = self._make_authenticated_request('GET', '/v2/positions')
            if response.status_code == 200:
                positions = response.json()['result']
                self.positions = {pos['product_id']: pos for pos in positions}
                return positions
        except Exception as e:
            print(f"❌ Error getting positions: {e}")
        return []
    
    async def emergency_close_all_positions(self):
        """Emergency close all positions with market orders"""
        try:
            print("🚨 EMERGENCY: Closing all positions with market orders")
            positions = await self.get_current_positions()
            
            for position in positions:
                if position['size'] != 0:
                    side = 'buy' if position['size'] < 0 else 'sell'
                    quantity = abs(position['size'])
                    
                    payload = {
                        "product_id": position['product_id'],
                        "size": quantity,
                        "side": side,
                        "order_type": "market_order",
                        "reduce_only": "true"
                    }
                    
                    response = self._make_authenticated_request('POST', '/v2/orders', 
                                                             str(payload).replace("'", '"'))
                    
                    if response.status_code == 200:
                        print(f"✅ Emergency close: {position['product_symbol']}")
                    
        except Exception as e:
            print(f"❌ Error in emergency close: {e}")
    
    def process_order_update(self, update: Dict):
        """Process order update from WebSocket"""
        try:
            order_id = update.get('order_id')
            if order_id in self.active_orders:
                self.active_orders[order_id].update(update)
                
                if update.get('state') in ['closed', 'cancelled']:
                    self.order_history.append(self.active_orders[order_id])
                    del self.active_orders[order_id]
                    
        except Exception as e:
            print(f"❌ Error processing order update: {e}")
    
    def process_position_update(self, update: Dict):
        """Process position update from WebSocket"""
        try:
            product_id = update.get('product_id')
            if product_id:
                self.positions[product_id] = update
        except Exception as e:
            print(f"❌ Error processing position update: {e}")
