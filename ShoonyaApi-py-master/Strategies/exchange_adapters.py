# exchange_adapters.py
import hashlib
import hmac
import requests
import time
from abc import ABC, abstractmethod
from typing import Dict, Any, Optional
import logging

class ExchangeAdapter(ABC):
    @abstractmethod
    def get_historical_data(self, symbol: str, timeframe: str, limit: int) -> Dict:
        pass
    
    @abstractmethod
    def place_order(self, symbol: str, side: str, quantity: float, order_type: str = 'market') -> Dict:
        pass
    
    @abstractmethod
    def get_positions(self) -> Dict:
        pass
    
    @abstractmethod
    def cancel_all_orders(self, symbol: str) -> Dict:
        pass

class DeltaExchangeAdapter(ExchangeAdapter):
    def __init__(self, api_key: str, api_secret: str, base_url: str = 'https://api.india.delta.exchange'):
        self.api_key = api_key
        self.api_secret = api_secret
        self.base_url = base_url
        self.logger = logging.getLogger(__name__)
    
    def _generate_signature(self, secret: str, message: str) -> str:
        message = bytes(message, 'utf-8')
        secret = bytes(secret, 'utf-8')
        hash = hmac.new(secret, message, hashlib.sha256)
        return hash.hexdigest()
    
    def _make_request(self, method: str, path: str, params: Dict = None, data: str = '') -> Dict:
        timestamp = str(int(time.time()))
        query_string = ''
        if params:
            query_string = '?' + '&'.join([f"{k}={v}" for k, v in params.items()])
        
        signature_data = method + timestamp + path + query_string + data
        signature = self._generate_signature(self.api_secret, signature_data)
        
        headers = {
            'api-key': self.api_key,
            'timestamp': timestamp,
            'signature': signature,
            'User-Agent': 'supertrend-bot',
            'Content-Type': 'application/json'
        }
        
        url = f"{self.base_url}{path}"
        
        try:
            response = requests.request(
                method, url, data=data, params=params, 
                timeout=(3, 27), headers=headers
            )
            response.raise_for_status()
            return response.json()
        except Exception as e:
            self.logger.error(f"Delta Exchange API error: {e}")
            return {'error': str(e)}
    
    def get_historical_data(self, symbol: str, timeframe: str, limit: int = 100) -> Dict:
        # Convert timeframe to Delta format (5m -> 5m, 1h -> 1h, etc.)
        path = '/v2/history/candles'
        params = {
            'symbol': symbol,
            'resolution': timeframe,
            'limit': limit
        }
        return self._make_request('GET', path, params)
    
    def place_order(self, symbol: str, side: str, quantity: float, order_type: str = 'market') -> Dict:
        path = '/v2/orders'
        
        # Get product_id for symbol (you might want to cache this)
        product_info = self._get_product_by_symbol(symbol)
        if 'error' in product_info:
            return product_info
        
        product_id = product_info.get('id')
        
        order_data = {
            "product_id": product_id,
            "size": int(quantity),  # Delta uses integer lot sizes
            "side": side.lower(),
            "order_type": f"{order_type}_order"
        }
        
        return self._make_request('POST', path, data=str(order_data).replace("'", '"'))
    
    def _get_product_by_symbol(self, symbol: str) -> Dict:
        path = f'/v2/products/{symbol}'
        return self._make_request('GET', path)
    
    def get_positions(self) -> Dict:
        path = '/v2/positions'
        return self._make_request('GET', path)
    
    def cancel_all_orders(self, symbol: str) -> Dict:
        # Get product_id first
        product_info = self._get_product_by_symbol(symbol)
        if 'error' in product_info:
            return product_info
        
        product_id = product_info.get('id')
        path = '/v2/orders/all'
        data = f'{{"product_id": {product_id}}}'
        return self._make_request('DELETE', path, data=data)

class KiteAdapter(ExchangeAdapter):
    def __init__(self, api_key: str, access_token: str):
        try:
            from kiteconnect import KiteConnect
            self.kite = KiteConnect(api_key=api_key)
            self.kite.set_access_token(access_token)
            self.logger = logging.getLogger(__name__)
        except ImportError:
            raise ImportError("Please install kiteconnect: pip install kiteconnect")
    
    def get_historical_data(self, symbol: str, timeframe: str, limit: int = 100) -> Dict:
        try:
            # Convert timeframe to Kite format
            interval_map = {'5m': '5minute', '15m': '15minute', '1h': 'hour', '1d': 'day'}
            interval = interval_map.get(timeframe, '5minute')
            
            from datetime import datetime, timedelta
            to_date = datetime.now()
            from_date = to_date - timedelta(days=30)  # Get last 30 days
            
            data = self.kite.historical_data(
                instrument_token=symbol,  # You'll need to map symbol to instrument_token
                from_date=from_date,
                to_date=to_date,
                interval=interval
            )
            
            return {'result': data}
        except Exception as e:
            self.logger.error(f"Kite API error: {e}")
            return {'error': str(e)}
    
    def place_order(self, symbol: str, side: str, quantity: float, order_type: str = 'market') -> Dict:
        try:
            order_id = self.kite.place_order(
                tradingsymbol=symbol,
                exchange=self.kite.EXCHANGE_NSE,  # Adjust as needed
                transaction_type=side.upper(),
                quantity=int(quantity),
                order_type=order_type.upper(),
                product=self.kite.PRODUCT_MIS  # Intraday
            )
            return {'order_id': order_id}
        except Exception as e:
            self.logger.error(f"Kite order error: {e}")
            return {'error': str(e)}
    
    def get_positions(self) -> Dict:
        try:
            positions = self.kite.positions()
            return positions
        except Exception as e:
            self.logger.error(f"Kite positions error: {e}")
            return {'error': str(e)}
    
    def cancel_all_orders(self, symbol: str) -> Dict:
        try:
            orders = self.kite.orders()
            cancelled = []
            for order in orders:
                if order['tradingsymbol'] == symbol and order['status'] == 'OPEN':
                    self.kite.cancel_order(order['order_id'])
                    cancelled.append(order['order_id'])
            return {'cancelled_orders': cancelled}
        except Exception as e:
            self.logger.error(f"Kite cancel orders error: {e}")
            return {'error': str(e)}
