# supertrend_strategy.py
import pandas as pd
import numpy as np
from typing import Tuple, Optional

class SupertrendStrategy:
    def __init__(self, period: int = 10, multiplier: float = 3.0, flip_strategy: bool = False):
        self.period = period
        self.multiplier = multiplier
        self.flip_strategy = flip_strategy
        self.last_signal = None
        
    def calculate_supertrend(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Calculate Supertrend indicator
        """
        # Calculate True Range
        df['tr1'] = df['high'] - df['low']
        df['tr2'] = abs(df['high'] - df['close'].shift(1))
        df['tr3'] = abs(df['low'] - df['close'].shift(1))
        df['tr'] = df[['tr1', 'tr2', 'tr3']].max(axis=1)
        
        # Calculate ATR
        df['atr'] = df['tr'].rolling(window=self.period).mean()
        
        # Calculate basic upper and lower bands
        df['hl2'] = (df['high'] + df['low']) / 2
        df['upper_band'] = df['hl2'] + (self.multiplier * df['atr'])
        df['lower_band'] = df['hl2'] - (self.multiplier * df['atr'])
        
        # Calculate final upper and lower bands
        df['final_upper_band'] = df['upper_band']
        df['final_lower_band'] = df['lower_band']
        
        for i in range(1, len(df)):
            # Final Upper Band
            if df['upper_band'].iloc[i] < df['final_upper_band'].iloc[i-1] or df['close'].iloc[i-1] > df['final_upper_band'].iloc[i-1]:
                df.loc[df.index[i], 'final_upper_band'] = df['upper_band'].iloc[i]
            else:
                df.loc[df.index[i], 'final_upper_band'] = df['final_upper_band'].iloc[i-1]
            
            # Final Lower Band
            if df['lower_band'].iloc[i] > df['final_lower_band'].iloc[i-1] or df['close'].iloc[i-1] < df['final_lower_band'].iloc[i-1]:
                df.loc[df.index[i], 'final_lower_band'] = df['lower_band'].iloc[i]
            else:
                df.loc[df.index[i], 'final_lower_band'] = df['final_lower_band'].iloc[i-1]
        
        # Calculate Supertrend
        df['supertrend'] = np.nan
        df['trend'] = np.nan
        
        for i in range(len(df)):
            if i == 0:
                df.loc[df.index[i], 'supertrend'] = df['final_upper_band'].iloc[i]
                df.loc[df.index[i], 'trend'] = -1
            else:
                if df['trend'].iloc[i-1] == -1 and df['close'].iloc[i] > df['final_upper_band'].iloc[i-1]:
                    df.loc[df.index[i], 'trend'] = 1
                    df.loc[df.index[i], 'supertrend'] = df['final_lower_band'].iloc[i]
                elif df['trend'].iloc[i-1] == 1 and df['close'].iloc[i] < df['final_lower_band'].iloc[i-1]:
                    df.loc[df.index[i], 'trend'] = -1
                    df.loc[df.index[i], 'supertrend'] = df['final_upper_band'].iloc[i]
                else:
                    df.loc[df.index[i], 'trend'] = df['trend'].iloc[i-1]
                    if df['trend'].iloc[i] == 1:
                        df.loc[df.index[i], 'supertrend'] = df['final_lower_band'].iloc[i]
                    else:
                        df.loc[df.index[i], 'supertrend'] = df['final_upper_band'].iloc[i]
        
        return df
    
    def generate_signal(self, df: pd.DataFrame) -> Optional[str]:
        """
        Generate trading signal based on Supertrend
        Returns: 'BUY', 'SELL', or None
        """
        if len(df) < 2:
            return None
        
        current_trend = df['trend'].iloc[-1]
        previous_trend = df['trend'].iloc[-2]
        
        signal = None
        
        # Trend change detection
        if previous_trend == -1 and current_trend == 1:
            signal = 'BUY'
        elif previous_trend == 1 and current_trend == -1:
            signal = 'SELL'
        
        # Apply flip strategy if enabled
        if self.flip_strategy and signal:
            signal = 'SELL' if signal == 'BUY' else 'BUY'
        
        # Avoid duplicate signals
        if signal == self.last_signal:
            signal = None
        else:
            self.last_signal = signal
        
        return signal
    
    def calculate_stop_loss_target(self, entry_price: float, signal: str, stop_loss_pct: float, target_pct: float) -> Tuple[float, float]:
        """
        Calculate stop loss and target prices
        """
        if signal == 'BUY':
            stop_loss = entry_price * (1 - stop_loss_pct / 100)
            target = entry_price * (1 + target_pct / 100)
        else:  # SELL
            stop_loss = entry_price * (1 + stop_loss_pct / 100)
            target = entry_price * (1 - target_pct / 100)
        
        return stop_loss, target
