"""
Indicator Factory - Pure Python Implementation
No TA-Lib dependency required
"""

import pandas as pd
import numpy as np
from typing import Dict, List, Optional
from collections import defaultdict, deque

from ..utils.logger import get_logger

class IndicatorFactory:
    def __init__(self, config):
        self.config = config
        self.logger = get_logger(__name__)
        
        # Data storage for calculations
        self.price_data = defaultdict(deque)  # symbol -> price history
        self.volume_data = defaultdict(deque)  # symbol -> volume history
        
        # Indicator settings
        self.indicators_config = config.get('indicators', {})
        
        # Maximum periods to keep
        self.max_periods = 200
    
    def calculate_all(self, symbol: str, candle: Dict) -> Dict:
        """Calculate all enabled indicators"""
        try:
            # Store price data
            self._store_candle_data(symbol, candle)
            
            indicators = {}
            
            # Calculate RSI
            if self.indicators_config.get('rsi', {}).get('enabled', False):
                indicators['rsi'] = self._calculate_rsi(symbol)
            
            # Calculate MACD
            if self.indicators_config.get('macd', {}).get('enabled', False):
                indicators['macd'] = self._calculate_macd(symbol)
            
            # Calculate Stochastic
            if self.indicators_config.get('stochastic', {}).get('enabled', False):
                indicators['stochastic'] = self._calculate_stochastic(symbol)
            
            # Calculate ADX
            if self.indicators_config.get('adx', {}).get('enabled', False):
                indicators['adx'] = self._calculate_adx(symbol)
            
            # Calculate SuperTrend
            if self.indicators_config.get('supertrend', {}).get('enabled', False):
                indicators['supertrend'] = self._calculate_supertrend(symbol)
            
            # Calculate ATR
            if self.indicators_config.get('atr', {}).get('enabled', False):
                indicators['atr'] = self._calculate_atr(symbol)
            
            # Calculate Pivot Points
            if self.indicators_config.get('pivot_points', {}).get('enabled', False):
                indicators['pivot_points'] = self._calculate_pivot_points(symbol)
            
            return indicators
            
        except Exception as e:
            self.logger.error(f"❌ Error calculating indicators: {e}")
            return {}
    
    def _store_candle_data(self, symbol: str, candle: Dict):
        """Store candle data for indicator calculations"""
        price_info = {
            'timestamp': candle['timestamp'],
            'open': candle['open'],
            'high': candle['high'],
            'low': candle['low'],
            'close': candle['close']
        }
        
        self.price_data[symbol].append(price_info)
        self.volume_data[symbol].append(candle['volume'])
        
        # Keep only required periods
        if len(self.price_data[symbol]) > self.max_periods:
            self.price_data[symbol].popleft()
            self.volume_data[symbol].popleft()
    
    def _get_price_series(self, symbol: str, field: str = 'close') -> pd.Series:
        """Get price series as pandas Series"""
        data = list(self.price_data[symbol])
        if not data:
            return pd.Series()
        
        values = [candle[field] for candle in data]
        return pd.Series(values)
    
    def _calculate_rsi(self, symbol: str) -> Dict:
        """Calculate RSI (Relative Strength Index)"""
        try:
            period = self.indicators_config.get('rsi', {}).get('period', 14)
            closes = self._get_price_series(symbol, 'close')
            
            if len(closes) < period + 1:
                return {'value': 50, 'signal': 'NEUTRAL'}
            
            # Calculate price changes
            delta = closes.diff()
            
            # Separate gains and losses
            gains = delta.where(delta > 0, 0)
            losses = -delta.where(delta < 0, 0)
            
            # Calculate average gains and losses
            avg_gains = gains.rolling(window=period).mean()
            avg_losses = losses.rolling(window=period).mean()
            
            # Calculate RS and RSI
            rs = avg_gains / avg_losses
            rsi = 100 - (100 / (1 + rs))
            
            current_rsi = rsi.iloc[-1]
            
            # Generate signal
            overbought = self.indicators_config.get('rsi', {}).get('overbought', 70)
            oversold = self.indicators_config.get('rsi', {}).get('oversold', 30)
            
            if current_rsi > overbought:
                signal = 'SELL'
            elif current_rsi < oversold:
                signal = 'BUY'
            else:
                signal = 'NEUTRAL'
            
            return {
                'value': current_rsi,
                'signal': signal,
                'overbought': overbought,
                'oversold': oversold
            }
            
        except Exception as e:
            self.logger.error(f"❌ Error calculating RSI: {e}")
            return {'value': 50, 'signal': 'NEUTRAL'}
    
    def _calculate_macd(self, symbol: str) -> Dict:
        """Calculate MACD (Moving Average Convergence Divergence)"""
        try:
            fast_period = self.indicators_config.get('macd', {}).get('fast_period', 12)
            slow_period = self.indicators_config.get('macd', {}).get('slow_period', 26)
            signal_period = self.indicators_config.get('macd', {}).get('signal_period', 9)
            
            closes = self._get_price_series(symbol, 'close')
            
            if len(closes) < slow_period + signal_period:
                return {'macd': 0, 'signal': 0, 'histogram': 0, 'trend': 'NEUTRAL'}
            
            # Calculate EMAs
            ema_fast = closes.ewm(span=fast_period).mean()
            ema_slow = closes.ewm(span=slow_period).mean()
            
            # Calculate MACD line
            macd_line = ema_fast - ema_slow
            
            # Calculate signal line
            signal_line = macd_line.ewm(span=signal_period).mean()
            
            # Calculate histogram
            histogram = macd_line - signal_line
            
            # Get current values
            current_macd = macd_line.iloc[-1]
            current_signal = signal_line.iloc[-1]
            current_histogram = histogram.iloc[-1]
            
            # Determine trend
            if current_macd > current_signal and current_histogram > 0:
                trend = 'BULLISH'
            elif current_macd < current_signal and current_histogram < 0:
                trend = 'BEARISH'
            else:
                trend = 'NEUTRAL'
            
            return {
                'macd': current_macd,
                'signal': current_signal,
                'histogram': current_histogram,
                'trend': trend
            }
            
        except Exception as e:
            self.logger.error(f"❌ Error calculating MACD: {e}")
            return {'macd': 0, 'signal': 0, 'histogram': 0, 'trend': 'NEUTRAL'}
    
    def _calculate_stochastic(self, symbol: str) -> Dict:
        """Calculate Stochastic Oscillator"""
        try:
            k_period = self.indicators_config.get('stochastic', {}).get('k_period', 14)
            d_period = self.indicators_config.get('stochastic', {}).get('d_period', 3)
            
            highs = self._get_price_series(symbol, 'high')
            lows = self._get_price_series(symbol, 'low')
            closes = self._get_price_series(symbol, 'close')
            
            if len(closes) < k_period:
                return {'k': 50, 'd': 50, 'signal': 'NEUTRAL'}
            
            # Calculate %K
            lowest_low = lows.rolling(window=k_period).min()
            highest_high = highs.rolling(window=k_period).max()
            
            k_percent = 100 * ((closes - lowest_low) / (highest_high - lowest_low))
            
            # Calculate %D (moving average of %K)
            d_percent = k_percent.rolling(window=d_period).mean()
            
            current_k = k_percent.iloc[-1]
            current_d = d_percent.iloc[-1]
            
            # Generate signal
            if current_k > 80 and current_d > 80:
                signal = 'SELL'
            elif current_k < 20 and current_d < 20:
                signal = 'BUY'
            else:
                signal = 'NEUTRAL'
            
            return {
                'k': current_k,
                'd': current_d,
                'signal': signal
            }
            
        except Exception as e:
            self.logger.error(f"❌ Error calculating Stochastic: {e}")
            return {'k': 50, 'd': 50, 'signal': 'NEUTRAL'}
    
    def _calculate_atr(self, symbol: str) -> Dict:
        """Calculate ATR (Average True Range)"""
        try:
            period = self.indicators_config.get('atr', {}).get('period', 14)
            
            highs = self._get_price_series(symbol, 'high')
            lows = self._get_price_series(symbol, 'low')
            closes = self._get_price_series(symbol, 'close')
            
            if len(closes) < period + 1:
                return {'value': 0, 'volatility': 'LOW'}
            
            # Calculate True Range
            prev_close = closes.shift(1)
            tr1 = highs - lows
            tr2 = abs(highs - prev_close)
            tr3 = abs(lows - prev_close)
            
            true_range = pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)
            
            # Calculate ATR
            atr = true_range.rolling(window=period).mean()
            current_atr = atr.iloc[-1]
            
            # Determine volatility level
            recent_atr = atr.tail(20).mean()
            if current_atr > recent_atr * 1.5:
                volatility = 'HIGH'
            elif current_atr < recent_atr * 0.5:
                volatility = 'LOW'
            else:
                volatility = 'MEDIUM'
            
            return {
                'value': current_atr,
                'volatility': volatility
            }
            
        except Exception as e:
            self.logger.error(f"❌ Error calculating ATR: {e}")
            return {'value': 0, 'volatility': 'LOW'}
    
    def _calculate_supertrend(self, symbol: str) -> Dict:
        """Calculate SuperTrend indicator"""
        try:
            period = self.indicators_config.get('supertrend', {}).get('period', 10)
            multiplier = self.indicators_config.get('supertrend', {}).get('multiplier', 3.0)
            
            highs = self._get_price_series(symbol, 'high')
            lows = self._get_price_series(symbol, 'low')
            closes = self._get_price_series(symbol, 'close')
            
            if len(closes) < period:
                return {'value': closes.iloc[-1] if len(closes) > 0 else 0, 'trend': 'NEUTRAL'}
            
            # Calculate ATR for SuperTrend
            prev_close = closes.shift(1)
            tr1 = highs - lows
            tr2 = abs(highs - prev_close)
            tr3 = abs(lows - prev_close)
            true_range = pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)
            atr = true_range.rolling(window=period).mean()
            
            # Calculate basic bands
            hl2 = (highs + lows) / 2
            upper_band = hl2 + (multiplier * atr)
            lower_band = hl2 - (multiplier * atr)
            
            # Calculate SuperTrend
            supertrend = pd.Series(index=closes.index, dtype=float)
            trend = pd.Series(index=closes.index, dtype=int)
            
            for i in range(len(closes)):
                if i == 0:
                    supertrend.iloc[i] = upper_band.iloc[i]
                    trend.iloc[i] = 1
                else:
                    if closes.iloc[i] <= supertrend.iloc[i-1]:
                        supertrend.iloc[i] = upper_band.iloc[i]
                        trend.iloc[i] = 1
                    else:
                        supertrend.iloc[i] = lower_band.iloc[i]
                        trend.iloc[i] = -1
            
            current_supertrend = supertrend.iloc[-1]
            current_trend = trend.iloc[-1]
            
            trend_signal = 'BULLISH' if current_trend == -1 else 'BEARISH'
            
            return {
                'value': current_supertrend,
                'trend': trend_signal
            }
            
        except Exception as e:
            self.logger.error(f"❌ Error calculating SuperTrend: {e}")
            return {'value': 0, 'trend': 'NEUTRAL'}
    
    def _calculate_adx(self, symbol: str) -> Dict:
        """Calculate ADX (Average Directional Index)"""
        try:
            period = self.indicators_config.get('adx', {}).get('period', 14)
            
            highs = self._get_price_series(symbol, 'high')
            lows = self._get_price_series(symbol, 'low')
            closes = self._get_price_series(symbol, 'close')
            
            if len(closes) < period * 2:
                return {'value': 0, 'strength': 'WEAK'}
            
            # Calculate True Range and Directional Movement
            prev_high = highs.shift(1)
            prev_low = lows.shift(1)
            prev_close = closes.shift(1)
            
            tr1 = highs - lows
            tr2 = abs(highs - prev_close)
            tr3 = abs(lows - prev_close)
            true_range = pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)
            
            plus_dm = highs - prev_high
            minus_dm = prev_low - lows
            
            plus_dm = plus_dm.where((plus_dm > minus_dm) & (plus_dm > 0), 0)
            minus_dm = minus_dm.where((minus_dm > plus_dm) & (minus_dm > 0), 0)
            
            # Calculate smoothed values
            atr = true_range.rolling(window=period).mean()
            plus_di = 100 * (plus_dm.rolling(window=period).mean() / atr)
            minus_di = 100 * (minus_dm.rolling(window=period).mean() / atr)
            
            # Calculate ADX
            dx = 100 * abs(plus_di - minus_di) / (plus_di + minus_di)
            adx = dx.rolling(window=period).mean()
            
            current_adx = adx.iloc[-1]
            
            # Determine trend strength
            if current_adx > 50:
                strength = 'VERY_STRONG'
            elif current_adx > 25:
                strength = 'STRONG'
            elif current_adx > 20:
                strength = 'MODERATE'
            else:
                strength = 'WEAK'
            
            return {
                'value': current_adx,
                'strength': strength,
                'plus_di': plus_di.iloc[-1],
                'minus_di': minus_di.iloc[-1]
            }
            
        except Exception as e:
            self.logger.error(f"❌ Error calculating ADX: {e}")
            return {'value': 0, 'strength': 'WEAK'}
    
    def _calculate_pivot_points(self, symbol: str) -> Dict:
        """Calculate Pivot Points"""
        try:
            # Get yesterday's data (last complete candle)
            price_data = list(self.price_data[symbol])
            if len(price_data) < 2:
                return {'pivot': 0, 'r1': 0, 'r2': 0, 's1': 0, 's2': 0}
            
            yesterday = price_data[-2]  # Previous candle
            high = yesterday['high']
            low = yesterday['low']
            close = yesterday['close']
            
            # Calculate pivot point
            pivot = (high + low + close) / 3
            
            # Calculate support and resistance levels
            r1 = (2 * pivot) - low
            r2 = pivot + (high - low)
            s1 = (2 * pivot) - high
            s2 = pivot - (high - low)
            
            return {
                'pivot': pivot,
                'r1': r1,
                'r2': r2,
                's1': s1,
                's2': s2
            }
            
        except Exception as e:
            self.logger.error(f"❌ Error calculating Pivot Points: {e}")
            return {'pivot': 0, 'r1': 0, 'r2': 0, 's1': 0, 's2': 0}
