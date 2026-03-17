"""Retry decorator with exponential backoff for resilient operations."""

import time
import random
import functools
from typing import Callable, Type, Tuple, Optional
from loguru import logger


def retry(
    max_attempts: int = 3,
    backoff_base: float = 2.0,
    backoff_max: float = 60.0,
    jitter: bool = True,
    exceptions: Tuple[Type[Exception], ...] = (Exception,),
    on_retry: Optional[Callable[[Exception, int], None]] = None
):
    """Decorator that retries a function with exponential backoff.
    
    Args:
        max_attempts: Maximum number of retry attempts (default: 3)
        backoff_base: Base for exponential backoff (default: 2.0)
        backoff_max: Maximum backoff time in seconds (default: 60.0)
        jitter: Add random jitter to backoff time (default: True)
        exceptions: Tuple of exception types to catch and retry
        on_retry: Optional callback function(exception, attempt) called on each retry
    
    Example:
        >>> @retry(max_attempts=3, exceptions=(requests.RequestException,))
        ... def download_file(url):
        ...     return requests.get(url)
        
        >>> @retry(max_attempts=5, backoff_base=1.5, jitter=True)
        ... def flaky_operation():
        ...     if random.random() < 0.7:
        ...         raise ConnectionError("Network issue")
        ...     return "Success"
    """
    def decorator(func: Callable) -> Callable:
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            last_exception = None
            
            for attempt in range(1, max_attempts + 1):
                try:
                    # Try to execute the function
                    result = func(*args, **kwargs)
                    
                    # Log success if this was a retry
                    if attempt > 1:
                        logger.success(
                            f"{func.__name__} succeeded on attempt {attempt}/{max_attempts}"
                        )
                    
                    return result
                    
                except exceptions as e:
                    last_exception = e
                    
                    # Don't retry on last attempt
                    if attempt >= max_attempts:
                        logger.error(
                            f"{func.__name__} failed after {max_attempts} attempts: {e}"
                        )
                        raise
                    
                    # Calculate backoff time
                    backoff_time = min(
                        backoff_base ** (attempt - 1),
                        backoff_max
                    )
                    
                    # Add jitter if enabled
                    if jitter:
                        backoff_time *= (0.5 + random.random())
                    
                    # Log retry
                    logger.warning(
                        f"{func.__name__} failed (attempt {attempt}/{max_attempts}): {e}. "
                        f"Retrying in {backoff_time:.2f}s..."
                    )
                    
                    # Call retry callback if provided
                    if on_retry:
                        try:
                            on_retry(e, attempt)
                        except Exception as callback_error:
                            logger.error(f"Retry callback failed: {callback_error}")
                    
                    # Wait before retry
                    if attempt < max_attempts:
                        time.sleep(backoff_time)
            
            # This should never be reached, but just in case
            if last_exception:
                raise last_exception
                
        return wrapper
    return decorator


def retry_with_timeout(
    timeout_seconds: float,
    max_attempts: int = 3,
    **retry_kwargs
):
    """Retry decorator with overall timeout.
    
    Args:
        timeout_seconds: Total timeout for all retry attempts
        max_attempts: Maximum number of retry attempts
        **retry_kwargs: Additional arguments passed to retry decorator
    
    Example:
        >>> @retry_with_timeout(timeout_seconds=30, max_attempts=5)
        ... def slow_operation():
        ...     time.sleep(2)
        ...     return "Done"
    """
    def decorator(func: Callable) -> Callable:
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            start_time = time.time()
            
            @retry(max_attempts=max_attempts, **retry_kwargs)
            def timed_func():
                # Check if we've exceeded timeout
                elapsed = time.time() - start_time
                if elapsed > timeout_seconds:
                    raise TimeoutError(
                        f"Operation timeout after {elapsed:.2f}s "
                        f"(limit: {timeout_seconds}s)"
                    )
                
                return func(*args, **kwargs)
            
            return timed_func()
        
        return wrapper
    return decorator


class RetryContext:
    """Context manager for retry logic with custom state tracking.
    
    Example:
        >>> ctx = RetryContext(max_attempts=3)
        >>> for attempt in ctx:
        ...     try:
        ...         result = risky_operation()
        ...         ctx.success()
        ...         break
        ...     except Exception as e:
        ...         ctx.failure(e)
    """
    
    def __init__(
        self,
        max_attempts: int = 3,
        backoff_base: float = 2.0,
        jitter: bool = True
    ):
        """Initialize retry context.
        
        Args:
            max_attempts: Maximum number of attempts
            backoff_base: Base for exponential backoff
            jitter: Add random jitter to backoff
        """
        self.max_attempts = max_attempts
        self.backoff_base = backoff_base
        self.jitter = jitter
        
        self.current_attempt = 0
        self.last_exception: Optional[Exception] = None
        self._succeeded = False
    
    def __iter__(self):
        """Iterate through retry attempts."""
        for attempt in range(1, self.max_attempts + 1):
            self.current_attempt = attempt
            yield attempt
            
            # If succeeded, stop iterating
            if self._succeeded:
                break
            
            # Calculate and apply backoff (except on last attempt)
            if attempt < self.max_attempts and not self._succeeded:
                backoff_time = self.backoff_base ** (attempt - 1)
                
                if self.jitter:
                    backoff_time *= (0.5 + random.random())
                
                logger.debug(f"Backoff: {backoff_time:.2f}s before attempt {attempt + 1}")
                time.sleep(backoff_time)
    
    def success(self):
        """Mark current attempt as successful."""
        self._succeeded = True
        if self.current_attempt > 1:
            logger.success(
                f"Operation succeeded on attempt {self.current_attempt}/{self.max_attempts}"
            )
    
    def failure(self, exception: Exception):
        """Record failure for current attempt.
        
        Args:
            exception: The exception that caused the failure
        """
        self.last_exception = exception
        logger.warning(
            f"Attempt {self.current_attempt}/{self.max_attempts} failed: {exception}"
        )
        
        if self.current_attempt >= self.max_attempts:
            logger.error(
                f"All {self.max_attempts} attempts failed. Last error: {exception}"
            )


if __name__ == "__main__":
    # Test retry decorator
    from src.utils.logger import setup_logging
    setup_logging()
    
    # Test 1: Successful retry
    attempt_count = 0
    
    @retry(max_attempts=3, backoff_base=1.5, jitter=False)
    def flaky_function():
        global attempt_count
        attempt_count += 1
        if attempt_count < 3:
            raise ConnectionError(f"Simulated failure {attempt_count}")
        return "Success!"
    
    print("Test 1: Successful retry")
    result = flaky_function()
    print(f"Result: {result}\n")
    
    # Test 2: Permanent failure
    @retry(max_attempts=2, exceptions=(ValueError,))
    def always_fails():
        raise ValueError("Always fails")
    
    print("Test 2: Permanent failure")
    try:
        always_fails()
    except ValueError as e:
        print(f"Caught expected error: {e}\n")
    
    # Test 3: Retry context
    print("Test 3: Retry context")
    ctx = RetryContext(max_attempts=3, backoff_base=1.2, jitter=False)
    
    for attempt in ctx:
        try:
            if attempt < 2:
                raise RuntimeError(f"Attempt {attempt} failed")
            print("Operation succeeded!")
            ctx.success()
        except Exception as e:
            ctx.failure(e)
    
    print("\nRetry tests completed!")
