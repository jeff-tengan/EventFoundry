"""Performance monitoring and benchmarking utilities."""

import time
import psutil
import functools
from typing import Callable, Dict, Any
from pathlib import Path
from loguru import logger


class Benchmark:
    """Context manager and decorator for performance monitoring."""
    
    def __init__(self, name: str, track_memory: bool = True, track_disk: bool = False):
        """
        Initialize benchmark tracker.
        
        Args:
            name: Name of the operation being benchmarked
            track_memory: Whether to track memory usage
            track_disk: Whether to track disk I/O
        """
        self.name = name
        self.track_memory = track_memory
        self.track_disk = track_disk
        
        self.start_time = None
        self.end_time = None
        self.start_memory = None
        self.end_memory = None
        self.peak_memory = None
        self.start_disk_io = None
        self.end_disk_io = None
        
        self.process = psutil.Process()
    
    def __enter__(self):
        """Start benchmarking."""
        self.start_time = time.time()
        
        if self.track_memory:
            self.start_memory = self.process.memory_info().rss / 1024**2  # MB
        
        if self.track_disk:
            self.start_disk_io = psutil.disk_io_counters()
        
        logger.info(f"Starting benchmark: {self.name}")
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """End benchmarking and log results."""
        self.end_time = time.time()
        duration = self.end_time - self.start_time
        
        results = {
            "name": self.name,
            "duration_seconds": round(duration, 2),
            "duration_minutes": round(duration / 60, 2)
        }
        
        if self.track_memory:
            self.end_memory = self.process.memory_info().rss / 1024**2  # MB
            memory_delta = self.end_memory - self.start_memory
            
            results["start_memory_mb"] = round(self.start_memory, 2)
            results["end_memory_mb"] = round(self.end_memory, 2)
            results["memory_delta_mb"] = round(memory_delta, 2)
            
            # Try to get peak memory
            try:
                self.peak_memory = self.process.memory_info().rss / 1024**2
                results["peak_memory_mb"] = round(self.peak_memory, 2)
            except:
                pass
        
        if self.track_disk:
            self.end_disk_io = psutil.disk_io_counters()
            if self.start_disk_io and self.end_disk_io:
                read_mb = (self.end_disk_io.read_bytes - self.start_disk_io.read_bytes) / 1024**2
                write_mb = (self.end_disk_io.write_bytes - self.start_disk_io.write_bytes) / 1024**2
                
                results["disk_read_mb"] = round(read_mb, 2)
                results["disk_write_mb"] = round(write_mb, 2)
        
        self.results = results
        
        # Log summary
        log_msg = f"Completed benchmark: {self.name} | Duration: {results['duration_seconds']}s"
        if self.track_memory:
            log_msg += f" | Memory Δ: {results.get('memory_delta_mb', 'N/A')}MB"
        if self.track_disk:
            log_msg += f" | Disk I/O: R={results.get('disk_read_mb', 0)}MB W={results.get('disk_write_mb', 0)}MB"
        
        logger.success(log_msg)
    
    def get_results(self) -> Dict[str, Any]:
        """Get benchmark results."""
        return self.results


def benchmark_function(name: str = None, track_memory: bool = True, track_disk: bool = False):
    """
    Decorator for benchmarking functions.
    
    Args:
        name: Optional name for the benchmark (defaults to function name)
        track_memory: Whether to track memory usage
        track_disk: Whether to track disk I/O
    
    Usage:
        @benchmark_function(track_memory=True)
        def my_function():
            # some work
            pass
    """
    def decorator(func: Callable):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            benchmark_name = name or func.__name__
            with Benchmark(benchmark_name, track_memory, track_disk) as bm:
                result = func(*args, **kwargs)
            return result
        return wrapper
    return decorator


def get_system_info() -> Dict[str, Any]:
    """
    Get current system resource information.
    
    Returns:
        Dictionary with CPU, memory, and disk information
    """
    return {
        "cpu_percent": psutil.cpu_percent(interval=1),
        "cpu_count": psutil.cpu_count(),
        "memory_total_gb": round(psutil.virtual_memory().total / 1024**3, 2),
        "memory_available_gb": round(psutil.virtual_memory().available / 1024**3, 2),
        "memory_percent": psutil.virtual_memory().percent,
        "disk_total_gb": round(psutil.disk_usage('/').total / 1024**3, 2),
        "disk_used_gb": round(psutil.disk_usage('/').used / 1024**3, 2),
        "disk_percent": psutil.disk_usage('/').percent
    }


if __name__ == "__main__":
    # Test benchmarking
    from src.utils.logger import setup_logging
    setup_logging()
    
    with Benchmark("test_operation", track_memory=True, track_disk=True):
        # Simulate some work
        data = [i**2 for i in range(1000000)]
        time.sleep(1)
    
    print("\nSystem Info:")
    import json
    print(json.dumps(get_system_info(), indent=2))
