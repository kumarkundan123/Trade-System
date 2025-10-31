# src/utils/logger.py
"""
Logging utility for the trading system
"""
import logging
import sys
from datetime import datetime
import os

def get_logger(name: str) -> logging.Logger:
    """Get configured logger instance"""
    
    # Create logger
    logger = logging.getLogger(name)
    
    # Avoid duplicate handlers
    if logger.handlers:
        return logger
    
    logger.setLevel(logging.INFO)
    
    # Create formatters
    detailed_formatter = logging.Formatter(
        '%(asctime)s | %(name)s | %(levelname)s | %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )
    
    simple_formatter = logging.Formatter(
        '%(asctime)s | %(levelname)s | %(message)s',
        datefmt='%H:%M:%S'
    )
    
    # Console handler
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(logging.INFO)
    console_handler.setFormatter(simple_formatter)
    logger.addHandler(console_handler)
    
    # File handler
    try:
        # Create logs directory if it doesn't exist
        os.makedirs('logs', exist_ok=True)
        
        # Create file handler with date in filename
        log_filename = f"logs/trading_system_{datetime.now().strftime('%Y%m%d')}.log"
        file_handler = logging.FileHandler(log_filename)
        file_handler.setLevel(logging.DEBUG)
        file_handler.setFormatter(detailed_formatter)
        logger.addHandler(file_handler)
        
    except Exception as e:
        logger.warning(f"Could not create file handler: {e}")
    
    return logger

# Create a simple print-based logger for immediate use
class SimpleLogger:
    def __init__(self, name: str):
        self.name = name
    
    def info(self, message: str):
        timestamp = datetime.now().strftime('%H:%M:%S')
        print(f"{timestamp} | INFO | {message}")
    
    def warning(self, message: str):
        timestamp = datetime.now().strftime('%H:%M:%S')
        print(f"{timestamp} | WARNING | {message}")
    
    def error(self, message: str):
        timestamp = datetime.now().strftime('%H:%M:%S')
        print(f"{timestamp} | ERROR | {message}")
    
    def critical(self, message: str):
        timestamp = datetime.now().strftime('%H:%M:%S')
        print(f"{timestamp} | CRITICAL | {message}")
    
    def debug(self, message: str):
        timestamp = datetime.now().strftime('%H:%M:%S')
        print(f"{timestamp} | DEBUG | {message}")
