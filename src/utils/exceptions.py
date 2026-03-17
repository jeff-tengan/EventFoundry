"""Custom exceptions for EventFoundry."""


class EventFoundryException(Exception):
    """Base exception for all EventFoundry errors."""
    
    def __init__(self, message: str, error_code: str = None, context: dict = None):
        """Initialize exception with optional metadata.
        
        Args:
            message: Error message
            error_code: Optional error code for categorization
            context: Optional context dictionary with additional info
        """
        super().__init__(message)
        self.message = message
        self.error_code = error_code
        self.context = context or {}


class RetryableError(EventFoundryException):
    """Base class for transient errors that are safe to retry.
    
    These errors indicate temporary issues that may resolve on retry,
    such as network timeouts, temporary resource unavailability, etc.
    """
    pass


class PermanentError(EventFoundryException):
    """Base class for permanent errors that should not be retried.
    
    These errors indicate fundamental issues that won't be resolved by
    retrying, such as invalid data, configuration errors, etc.
    """
    pass


class DataDownloadError(RetryableError):
    """Raised when data download fails.
    
    This error can typically be recovered by retrying.
    """
    pass


class SchemaValidationError(PermanentError):
    """Raised when data schema validation fails.
    
    This indicates corrupted or invalid data that should be re-downloaded.
    """
    pass


class TemporalLeakageError(PermanentError):
    """Raised when temporal data leakage is detected in features.
    
    This is a critical error that indicates incorrect feature engineering.
    """
    pass


class InsufficientMemoryError(RetryableError):
    """Raised when available memory is insufficient for operation.
    
    Suggests reducing batch size or enabling streaming mode.
    May be retryable with different parameters.
    """
    pass


class CheckpointError(PermanentError):
    """Raised when checkpoint save/load fails."""
    pass


class ConfigurationError(PermanentError):
    """Raised when configuration is invalid or missing.
    
    Should be fixed by correcting configuration, not by retrying.
    """
    pass


class ConnectionPoolExhaustedError(RetryableError):
    """Raised when connection pool has no available connections.
    
    Retrying after timeout may succeed.
    """
    pass


class CacheError(EventFoundryException):
    """Raised when cache operations fail.
    
    Can be retryable or permanent depending on the underlying cause.
    """
    pass


# Backward-compatible alias kept for older imports and notebooks.
TaxiFlowException = EventFoundryException
