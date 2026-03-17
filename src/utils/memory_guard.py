"""Memory guard decorator to prevent OOM errors with automatic fallback."""

import psutil
import functools
from typing import Callable, Optional
from loguru import logger

from src.utils.exceptions import InsufficientMemoryError


def get_available_memory_gb() -> float:
    """Get available system memory in GB."""
    mem = psutil.virtual_memory()
    return mem.available / (1024 ** 3)


def get_memory_usage_percent() -> float:
    """Get current memory usage percentage."""
    mem = psutil.virtual_memory()
    return mem.percent


class MemoryGuard:
    """Memory monitoring and guard for operations."""
    
    def __init__(
        self,
        max_memory_gb: float = 6.0,
        warning_threshold: float = 0.75,
        critical_threshold: float = 0.90
    ):
        """Initialize memory guard.
        
        Args:
            max_memory_gb: Maximum memory to use (GB)
            warning_threshold: Warning threshold (0.0-1.0)
            critical_threshold: Critical threshold (0.0-1.0)
        """
        self.max_memory_gb = max_memory_gb
        self.warning_threshold = warning_threshold
        self.critical_threshold = critical_threshold
    
    def check_available_memory(self, required_gb: float = 0) -> bool:
        """Check if sufficient memory is available.
        
        Args:
            required_gb: Required memory in GB
            
        Returns:
            True if sufficient memory available
        """
        available = get_available_memory_gb()
        usage = get_memory_usage_percent()
        
        # Check if we have enough memory
        if available < required_gb:
            logger.warning(
                f"Insufficient memory: {available:.2f}GB available, "
                f"{required_gb:.2f}GB required"
            )
            return False
        
        # Check if we're approaching limits
        if usage > self.critical_threshold * 100:
            logger.error(
                f"Critical memory usage: {usage:.1f}% "
                f"(threshold: {self.critical_threshold*100:.1f}%)"
            )
            return False
        elif usage > self.warning_threshold * 100:
            logger.warning(
                f"High memory usage: {usage:.1f}% "
                f"(threshold: {self.warning_threshold*100:.1f}%)"
            )
        
        return True
    
    def get_memory_stats(self) -> dict:
        """Get current memory statistics.
        
        Returns:
            Dictionary with memory stats
        """
        mem = psutil.virtual_memory()
        return {
            'total_gb': mem.total / (1024 ** 3),
            'available_gb': mem.available / (1024 ** 3),
            'used_gb': mem.used / (1024 ** 3),
            'percent': mem.percent,
            'max_allowed_gb': self.max_memory_gb,
            'warning_threshold_percent': self.warning_threshold * 100,
            'critical_threshold_percent': self.critical_threshold * 100
        }


def memory_guard(
    max_memory_gb: float = 6.0,
    fallback_to_streaming: bool = True,
    streaming_param: str = 'streaming'
):
    """Decorator to guard against OOM with automatic streaming fallback.
    
    Args:
        max_memory_gb: Maximum memory allowed for operation
        fallback_to_streaming: If True, retry with streaming=True on OOM
        streaming_param: Parameter name for streaming flag
    
    Example:
        >>> @memory_guard(max_memory_gb=4, fallback_to_streaming=True)
        ... def process_data(df, streaming=False):
        ...     # If memory is low, automatically retries with streaming=True
        ...     return df.process()
    """
    def decorator(func: Callable) -> Callable:
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            guard = MemoryGuard(max_memory_gb=max_memory_gb)
            
            # Check memory before operation
            available = get_available_memory_gb()
            usage = get_memory_usage_percent()
            
            logger.debug(
                f"{func.__name__}: Memory check - "
                f"{available:.2f}GB available, {usage:.1f}% used"
            )
            
            # If memory is critical and fallback enabled, use streaming
            if (
                fallback_to_streaming and 
                streaming_param in func.__code__.co_varnames and
                usage > 75  # Use streaming if >75% memory used
            ):
                if streaming_param not in kwargs or not kwargs[streaming_param]:
                    logger.warning(
                        f"{func.__name__}: High memory usage ({usage:.1f}%), "
                        f"enabling streaming mode"
                    )
                    kwargs[streaming_param] = True
            
            try:
                # Execute function
                result = func(*args, **kwargs)
                
                # Log memory after operation
                final_usage = get_memory_usage_percent()
                logger.debug(
                    f"{func.__name__}: Completed - memory usage: {final_usage:.1f}%"
                )
                
                return result
                
            except MemoryError as e:
                logger.error(f"{func.__name__}: MemoryError - {e}")
                
                # If not already using streaming and fallback enabled, retry
                if (
                    fallback_to_streaming and
                    streaming_param in func.__code__.co_varnames and
                    not kwargs.get(streaming_param, False)
                ):
                    logger.warning(
                        f"{func.__name__}: Retrying with streaming mode enabled"
                    )
                    kwargs[streaming_param] = True
                    return func(*args, **kwargs)
                else:
                    raise InsufficientMemoryError(
                        f"Out of memory in {func.__name__}",
                        error_code="OOM",
                        context={'max_memory_gb': max_memory_gb}
                    )
        
        return wrapper
    return decorator


def require_memory(min_memory_gb: float):
    """Decorator to check minimum memory requirement before execution.
    
    Args:
        min_memory_gb: Minimum required memory in GB
        
    Raises:
        InsufficientMemoryError: If insufficient memory available
    
    Example:
        >>> @require_memory(min_memory_gb=2.0)
        ... def memory_intensive_task():
        ...     # Will only run if at least 2GB available
        ...     pass
    """
    def decorator(func: Callable) -> Callable:
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            available = get_available_memory_gb()
            
            if available < min_memory_gb:
                raise InsufficientMemoryError(
                    f"{func.__name__} requires {min_memory_gb:.2f}GB memory, "
                    f"but only {available:.2f}GB available",
                    error_code="INSUFFICIENT_MEMORY",
                    context={
                        'required_gb': min_memory_gb,
                        'available_gb': available
                    }
                )
            
            logger.debug(
                f"{func.__name__}: Memory check passed - "
                f"{available:.2f}GB available (required: {min_memory_gb:.2f}GB)"
            )
            
            return func(*args, **kwargs)
        
        return wrapper
    return decorator


if __name__ == "__main__":
    # Test memory guard
    from src.utils.logger import setup_logging
    setup_logging()
    
    # Test 1: Memory guard with streaming fallback
    @memory_guard(max_memory_gb=4, fallback_to_streaming=True)
    def process_dataframe(size_mb, streaming=False):
        """Simulate DataFrame processing."""
        mode = "streaming" if streaming else "eager"
        logger.info(f"Processing {size_mb}MB in {mode} mode")
        return f"Processed in {mode} mode"
    
    print("Test 1: Memory guard")
    result = process_dataframe(100)
    print(f"Result: {result}\n")
    
    # Test 2: Memory requirement check
    @require_memory(min_memory_gb=0.1)
    def small_task():
        return "Small task completed"
    
    print("Test 2: Memory requirement")
    result = small_task()
    print(f"Result: {result}\n")
    
    # Test 3: Memory stats
    guard = MemoryGuard()
    stats = guard.get_memory_stats()
    print(f"Test 3: Memory stats\n{stats}\n")
    
    # Test 4: Available memory check
    available = get_available_memory_gb()
    usage = get_memory_usage_percent()
    print(f"Test 4: System memory")
    print(f"Available: {available:.2f}GB")
    print(f"Usage: {usage:.1f}%\n")
    
    print("Memory guard tests completed!")
