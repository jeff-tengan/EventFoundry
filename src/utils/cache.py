"""Memory-aware LRU cache for expensive operations."""

import time
import sys
from collections import OrderedDict
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Optional, Callable
import threading
from loguru import logger


@dataclass
class CacheEntry:
    """Represents a cached value with metadata."""
    
    key: str
    value: Any
    created_at: datetime
    last_accessed: datetime
    size_bytes: int
    access_count: int
    
    def is_expired(self, ttl_seconds: int) -> bool:
        """Check if entry has expired based on TTL."""
        age = (datetime.now() - self.created_at).total_seconds()
        return age > ttl_seconds
    
    def touch(self):
        """Update last accessed time and increment access count."""
        self.last_accessed = datetime.now()
        self.access_count += 1


class SmartCache:
    """Memory-aware LRU cache with TTL and automatic eviction.
    
    Features:
    - LRU eviction policy
    - TTL-based expiration
    - Memory pressure monitoring
    - Thread-safe operations
    - Hit/miss statistics
    
    Example:
        >>> cache = SmartCache(max_memory_mb=100, ttl_seconds=3600)
        >>> cache.set("expensive_query", result_df)
        >>> result = cache.get("expensive_query")
        >>> stats = cache.get_stats()
    """
    
    def __init__(
        self,
        max_memory_mb: int = 500,
        ttl_seconds: int = 3600,
        max_items: int = 1000
    ):
        """Initialize cache.
        
        Args:
            max_memory_mb: Maximum memory usage in megabytes
            ttl_seconds: Time-to-live for cached entries in seconds
            max_items: Maximum number of items to cache
        """
        self.max_memory_bytes = max_memory_mb * 1024 * 1024
        self.ttl_seconds = ttl_seconds
        self.max_items = max_items
        
        self._cache: OrderedDict[str, CacheEntry] = OrderedDict()
        self._lock = threading.RLock()
        
        # Statistics
        self._hits = 0
        self._misses = 0
        self._evictions = 0
        self._current_size_bytes = 0
        
        logger.info(
            f"SmartCache initialized: max_memory={max_memory_mb}MB, "
            f"ttl={ttl_seconds}s, max_items={max_items}"
        )
    
    def get(self, key: str) -> Optional[Any]:
        """Get value from cache.
        
        Args:
            key: Cache key
            
        Returns:
            Cached value or None if not found/expired
        """
        with self._lock:
            entry = self._cache.get(key)
            
            if entry is None:
                self._misses += 1
                logger.debug(f"Cache miss: {key}")
                return None
            
            # Check expiration
            if entry.is_expired(self.ttl_seconds):
                logger.debug(f"Cache expired: {key}")
                self._remove_entry(key)
                self._misses += 1
                return None
            
            # Update LRU order
            self._cache.move_to_end(key)
            entry.touch()
            
            self._hits += 1
            logger.debug(f"Cache hit: {key} (accessed {entry.access_count} times)")
            return entry.value
    
    def set(self, key: str, value: Any, size_bytes: Optional[int] = None):
        """Set value in cache.
        
        Args:
            key: Cache key
            value: Value to cache
            size_bytes: Size of value in bytes (auto-calculated if None)
        """
        with self._lock:
            # Calculate size if not provided
            if size_bytes is None:
                size_bytes = self._estimate_size(value)
            
            # Check if single item exceeds max memory
            if size_bytes > self.max_memory_bytes:
                logger.warning(
                    f"Item too large to cache: {key} ({size_bytes / 1024**2:.2f}MB)"
                )
                return
            
            # Remove existing entry if present
            if key in self._cache:
                self._remove_entry(key)
            
            # Evict entries if needed
            self._evict_if_needed(size_bytes)
            
            # Create and store entry
            entry = CacheEntry(
                key=key,
                value=value,
                created_at=datetime.now(),
                last_accessed=datetime.now(),
                size_bytes=size_bytes,
                access_count=0
            )
            
            self._cache[key] = entry
            self._current_size_bytes += size_bytes
            
            logger.debug(
                f"Cached: {key} ({size_bytes / 1024:.1f}KB, "
                f"total: {self._current_size_bytes / 1024**2:.1f}MB)"
            )
    
    def invalidate(self, key: str) -> bool:
        """Remove entry from cache.
        
        Args:
            key: Cache key to invalidate
            
        Returns:
            True if entry was removed, False if not found
        """
        with self._lock:
            if key in self._cache:
                self._remove_entry(key)
                logger.debug(f"Invalidated: {key}")
                return True
            return False
    
    def clear(self):
        """Clear all cached entries."""
        with self._lock:
            self._cache.clear()
            self._current_size_bytes = 0
            logger.info("Cache cleared")
    
    def _remove_entry(self, key: str):
        """Internal method to remove entry and update size."""
        entry = self._cache.pop(key, None)
        if entry:
            self._current_size_bytes -= entry.size_bytes
    
    def _evict_if_needed(self, new_item_size: int):
        """Evict entries if memory limit would be exceeded."""
        # Evict expired entries first
        self._evict_expired()
        
        # Check if we need to evict by memory
        while (
            self._current_size_bytes + new_item_size > self.max_memory_bytes
            and len(self._cache) > 0
        ):
            # Evict LRU item (first item in OrderedDict)
            key, entry = self._cache.popitem(last=False)
            self._current_size_bytes -= entry.size_bytes
            self._evictions += 1
            logger.debug(
                f"Evicted (memory pressure): {key} "
                f"({entry.size_bytes / 1024:.1f}KB)"
            )
        
        # Check if we need to evict by count
        while len(self._cache) >= self.max_items:
            key, entry = self._cache.popitem(last=False)
            self._current_size_bytes -= entry.size_bytes
            self._evictions += 1
            logger.debug(f"Evicted (max items): {key}")
    
    def _evict_expired(self):
        """Remove all expired entries."""
        expired_keys = [
            key for key, entry in self._cache.items()
            if entry.is_expired(self.ttl_seconds)
        ]
        
        for key in expired_keys:
            self._remove_entry(key)
            self._evictions += 1
            logger.debug(f"Evicted (expired): {key}")
    
    def _estimate_size(self, obj: Any) -> int:
        """Estimate object size in bytes.
        
        This is a rough estimate. For more accurate sizing,
        consider using pympler or similar libraries.
        """
        try:
            return sys.getsizeof(obj)
        except Exception:
            # Default estimate for unknown types
            return 1024
    
    def get_stats(self) -> dict:
        """Get cache statistics.
        
        Returns:
            Dictionary with cache metrics
        """
        with self._lock:
            total_requests = self._hits + self._misses
            hit_rate = (self._hits / total_requests * 100) if total_requests > 0 else 0
            
            return {
                'hits': self._hits,
                'misses': self._misses,
                'total_requests': total_requests,
                'hit_rate_percent': round(hit_rate, 2),
                'evictions': self._evictions,
                'current_items': len(self._cache),
                'max_items': self.max_items,
                'current_size_mb': round(self._current_size_bytes / 1024**2, 2),
                'max_size_mb': round(self.max_memory_bytes / 1024**2, 2),
                'memory_usage_percent': round(
                    (self._current_size_bytes / self.max_memory_bytes * 100), 2
                )
            }
    
    def cached(self, ttl: Optional[int] = None):
        """Decorator for caching function results.
        
        Args:
            ttl: Optional TTL override for this cache entry
            
        Example:
            >>> cache = SmartCache()
            >>> @cache.cached(ttl=300)
            ... def expensive_computation(x):
            ...     return x ** 2
        """
        def decorator(func: Callable) -> Callable:
            def wrapper(*args, **kwargs):
                # Create cache key from function name and arguments
                cache_key = f"{func.__name__}_{hash((args, frozenset(kwargs.items())))}"
                
                # Try to get from cache
                result = self.get(cache_key)
                if result is not None:
                    return result
                
                # Compute and cache result
                result = func(*args, **kwargs)
                
                # Use custom TTL if provided
                if ttl is not None:
                    original_ttl = self.ttl_seconds
                    self.ttl_seconds = ttl
                    self.set(cache_key, result)
                    self.ttl_seconds = original_ttl
                else:
                    self.set(cache_key, result)
                
                return result
            
            return wrapper
        return decorator


if __name__ == "__main__":
    # Test cache
    from src.utils.logger import setup_logging
    setup_logging()
    
    cache = SmartCache(max_memory_mb=1, ttl_seconds=5, max_items=3)
    
    # Test basic operations
    cache.set("key1", "value1", size_bytes=100)
    cache.set("key2", "value2", size_bytes=100)
    
    print(f"Get key1: {cache.get('key1')}")
    print(f"Get key2: {cache.get('key2')}")
    print(f"Get missing: {cache.get('missing')}")
    
    # Test LRU eviction
    cache.set("key3", "value3", size_bytes=100)
    cache.set("key4", "value4", size_bytes=100)  # Should evict key1
    
    print(f"After eviction - key1: {cache.get('key1')}")  # Should be None
    print(f"After eviction - key4: {cache.get('key4')}")
    
    # Test TTL expiration
    print("Waiting for TTL expiration...")
    time.sleep(6)
    print(f"After TTL - key2: {cache.get('key2')}")  # Should be None
    
    # Print stats
    stats = cache.get_stats()
    print(f"\nCache stats: {stats}")
    
    # Test decorator
    @cache.cached(ttl=300)
    def expensive_function(x):
        print(f"Computing {x}...")
        return x ** 2
    
    print(f"\nFirst call: {expensive_function(5)}")
    print(f"Second call (cached): {expensive_function(5)}")
    
    print("\nCache test completed!")
