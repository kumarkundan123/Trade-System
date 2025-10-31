# main.py
import pandas as pd
import time
import logging
from datetime import datetime
from config import Config
from supertrend_strategy import SupertrendStrategy
from exchange_adapters import DeltaExchangeAdapter, KiteAdapter
from position_manager import PositionManager

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('supertrend_bot.log'),
        logging.StreamHandler()
    ]
)

class SupertrendBot:
    def __init__(self, config_file='strategy_config.json'):
        self.config = Config(config_file)
        self.strategy = SupertrendStrategy(
            period=self.config.supertrend_period,
            multiplier=self.config.supertrend_multiplier,
            flip_strategy=self.config.flip_strategy
        )
        
        # Initialize exchange adapter
        if self.config.active_exchange == 'delta':
            self.exchange = DeltaExchangeAdapter(
                api_key=self.config.delta_credentials['api_key'],
                api_secret=self.config.delta_credentials['api_secret']
            )
        elif self.config.active_exchange == 'kite':
            self.exchange = KiteAdapter(
                api_key=self.config.kite_credentials['api_key'],
                access_token=self.config.kite_credentials['access_token']
            )
        else:
            raise ValueError("Invalid exchange specified in config")
        
        self.position_manager = PositionManager(self.exchange, self.config)
        self.logger = logging.getLogger(__name__)
    
    def get_market_data(self) -> pd.DataFrame:
        """Fetch market data and prepare for analysis"""
        try:
            data = self.exchange.get_historical_data(
                symbol=self.config.trading_symbol,
                timeframe=self.config.timeframe,
                limit=100
            )
            
            if 'error' in data:
                self.logger.error(f"Error fetching data: {data['error']}")
                return pd.DataFrame()
            
            # Convert to DataFrame (format depends on exchange)
            if self.config.active_exchange == 'delta':
                # Delta format conversion
                candles = data.get('result', [])
                df = pd.DataFrame(candles, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
                df['timestamp'] = pd.to_datetime(df['timestamp'], unit='s')
            else:
                # Kite format conversion
                df = pd.DataFrame(data.get('result', []))
                df['timestamp'] = pd.to_datetime(df['date'])
            
            df.set_index('timestamp', inplace=True)
            df = df.astype(float)
            
            return df
            
        except Exception as e:
            self.logger.error(f"Error processing market data: {e}")
            return pd.DataFrame()
    
    def run_strategy(self):
        """Main strategy execution loop"""
        self.logger.info("Starting Supertrend Bot...")
        self.logger.info(f"Exchange: {self.config.active_exchange}")
        self.logger.info(f"Symbol: {self.config.trading_symbol}")
        self.logger.info(f"Flip Strategy: {self.config.flip_strategy}")
        
        while True:
            try:
                # Get market data
                df = self.get_market_data()
                if df.empty:
                    time.sleep(60)  # Wait 1 minute before retry
                    continue
                
                # Calculate Supertrend
                df = self.strategy.calculate_supertrend(df)
                current_price = df['close'].iloc[-1]
                
                # Check exit conditions for existing position
                if self.position_manager.has_open_position():
                    if self.position_manager.check_exit_conditions(current_price):
                        continue  # Position was closed, continue to next iteration
                
                # Generate signal only if no open position
                if not self.position_manager.has_open_position():
                    signal = self.strategy.generate_signal(df)
                    
                    if signal:
                        self.logger.info(f"Signal generated: {signal} at price {current_price}")
                        success = self.position_manager.open_position(signal, current_price)
                        
                        if success:
                            self.logger.info(f"Position opened successfully")
                        else:
                            self.logger.error(f"Failed to open position")
                
                # Log current status
                trend = "Bullish" if df['trend'].iloc[-1] == 1 else "Bearish"
                self.logger.info(f"Price: {current_price:.4f}, Trend: {trend}, Supertrend: {df['supertrend'].iloc[-1]:.4f}")
                
                # Wait for next candle (5 minutes for 5m timeframe)
                time.sleep(300)  # 5 minutes
                
            except KeyboardInterrupt:
                self.logger.info("Bot stopped by user")
                break
            except Exception as e:
                self.logger.error(f"Unexpected error: {e}")
                time.sleep(60)  # Wait 1 minute before retry

if __name__ == "__main__":
    bot = SupertrendBot()
    bot.run_strategy()
