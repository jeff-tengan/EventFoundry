"""Centralized logging configuration using Loguru."""

import sys
from pathlib import Path
from loguru import logger
import yaml


def setup_logging(config_path: str = "config.yaml", log_file: str = None):
    """
    Configure Loguru logger based on configuration file.
    
    Args:
        config_path: Path to configuration YAML file
        log_file: Optional override for log file path
    """
    # Load configuration
    with open(config_path, 'r') as f:
        config = yaml.safe_load(f)
    
    log_config = config.get('logging', {})
    
    # Remove default handler
    logger.remove()
    
    # Console handler with color
    logger.add(
        sys.stderr,
        format=log_config.get('format', 
               "<green>{time:YYYY-MM-DD HH:mm:ss}</green> | "
               "<level>{level: <8}</level> | "
               "<cyan>{name}</cyan>:<cyan>{function}</cyan>:<cyan>{line}</cyan> - "
               "<level>{message}</level>"),
        level=log_config.get('level', 'INFO'),
        colorize=True
    )
    
    # File handler with rotation
    if log_file or log_config.get('file'):
        log_path = Path(log_file or log_config['file'])
        log_path.parent.mkdir(parents=True, exist_ok=True)
        
        logger.add(
            str(log_path),
            format=log_config.get('format'),
            level=log_config.get('level', 'INFO'),
            rotation=log_config.get('rotation', '100 MB'),
            retention=log_config.get('retention', '30 days'),
            compression="zip"
        )
    
    logger.info(f"Logging initialized with level: {log_config.get('level', 'INFO')}")
    return logger


def get_logger(name: str = None):
    """
    Get a logger instance.
    
    Args:
        name: Optional logger name
        
    Returns:
        Logger instance
    """
    if name:
        return logger.bind(name=name)
    return logger


if __name__ == "__main__":
    # Test logging
    setup_logging()
    logger.info("This is an info message")
    logger.warning("This is a warning")
    logger.error("This is an error")
    logger.success("This is a success message")
