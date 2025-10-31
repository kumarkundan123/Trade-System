#!/usr/bin/env python3
"""
Delta Exchange Straddle Trading System
Main application entry point
"""

import asyncio
import signal
import sys
import os
from pathlib import Path

# Add project root to path
project_root = Path(__file__).parent
sys.path.insert(0, str(project_root))

from ..core.trading_system import TradingSystem
from src.utils.logger import setup_logger
from src.utils.config_manager import ConfigManager

class StraddleTradingApp:
    def __init__(self):
        self.config = ConfigManager()
        self.logger = setup_logger(self.config.get('logging'))
        self.trading_system = None
        self.running = False
        
    async def start(self):
        """Start the trading system"""
        try:
            self.logger.info("🚀 Starting Delta Exchange Straddle Trading System")
            
            # Initialize trading system
            self.trading_system = TradingSystem(self.config)
            
            # Setup signal handlers for graceful shutdown
            signal.signal(signal.SIGINT, self._signal_handler)
            signal.signal(signal.SIGTERM, self._signal_handler)
            
            # Start the trading system
            self.running = True
            await self.trading_system.start()
            
            # Keep running until stopped
            while self.running:
                await asyncio.sleep(1)
                
        except Exception as e:
            self.logger.error(f"❌ Failed to start trading system: {e}")
            raise
        finally:
            await self.cleanup()
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals"""
        self.logger.info(f"🛑 Received signal {signum}, shutting down...")
        self.running = False
    
    async def cleanup(self):
        """Cleanup resources"""
        if self.trading_system:
            await self.trading_system.stop()
        self.logger.info("✅ Trading system stopped")

async def main():
    """Main entry point"""
    # Create logs directory
    os.makedirs('logs', exist_ok=True)
    
    app = StraddleTradingApp()
    await app.start()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n👋 Goodbye!")
    except Exception as e:
        print(f"💥 Fatal error: {e}")
        sys.exit(1)
