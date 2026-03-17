"""Memory monitoring and management utilities."""

import psutil
from loguru import logger
from typing import Optional
from src.utils.exceptions import InsufficientMemoryError


class MemoryMonitor:
    """Monitor and manage memory usage for data processing."""
    
    def __init__(self, threshold_gb: float = 6.0, warning_threshold_gb: float = 4.0):
        """
        Initialize memory monitor.
        
        Args:
            threshold_gb: Critical threshold in GB - raise error if below this
            warning_threshold_gb: Warning threshold in GB - log warning if below this
        """
        self.threshold_bytes = threshold_gb * 1024**3
        self.warning_threshold_bytes = warning_threshold_gb * 1024**3
    
    def check_memory(self, operation: str = "operation") -> bool:
        """
        Check if sufficient memory is available.
        
        Args:
            operation: Name of operation being performed (for logging)
            
        Returns:
            True if memory is sufficient
            
        Raises:
            InsufficientMemoryError: If memory is below critical threshold
        """
        mem = psutil.virtual_memory()
        available_gb = mem.available / 1024**3
        
        if mem.available < self.threshold_bytes:
            logger.error(
                f"Insufficient memory for {operation}: "
                f"{available_gb:.1f} GB available (threshold: {self.threshold_bytes/1024**3:.1f} GB)"
            )
            raise InsufficientMemoryError(
                f"Only {available_gb:.1f} GB available. "
                f"Try reducing batch_size or enabling streaming mode."
            )
        
        if mem.available < self.warning_threshold_bytes:
            logger.warning(
                f"Low memory warning for {operation}: "
                f"{available_gb:.1f} GB available"
            )
        
        return True
    
    def suggest_batch_size(self, row_size_bytes: int = 1000) -> int:
        """
        Calculate optimal batch size based on available memory.
        
        Args:
            row_size_bytes: Estimated bytes per row
            
        Returns:
            Suggested batch size (number of rows)
        """
        mem = psutil.virtual_memory()
        # Use 50% of available memory for batch
        usable_bytes = mem.available * 0.5
        
        suggested_batch = int(usable_bytes / row_size_bytes)
        
        # Clamp to reasonable range
        min_batch = 10_000
        max_batch = 1_000_000
        
        batch_size = max(min_batch, min(suggested_batch, max_batch))
        
        logger.debug(
            f"Suggested batch size: {batch_size:,} rows "
            f"(available memory: {mem.available/1024**3:.1f} GB)"
        )
        
        return batch_size
    
    def get_memory_info(self) -> dict:
        """
        Get current memory statistics.
        
        Returns:
            Dictionary with memory info
        """
        mem = psutil.virtual_memory()
        swap = psutil.swap_memory()
        
        return {
            'total_gb': mem.total / 1024**3,
            'available_gb': mem.available / 1024**3,
            'used_gb': mem.used / 1024**3,
            'percent': mem.percent,
            'swap_used_gb': swap.used / 1024**3,
            'swap_percent': swap.percent
        }
    
    def log_memory_status(self):
        """Log current memory status."""
        info = self.get_memory_info()
        logger.info(
            f"Memory: {info['used_gb']:.1f}/{info['total_gb']:.1f} GB "
            f"({info['percent']:.1f}% used), "
            f"{info['available_gb']:.1f} GB available"
        )


# Global instance
memory_monitor = MemoryMonitor()
