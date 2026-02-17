"""
Retry logic with exponential backoff.
Decorator and utility functions for handling transient failures.
"""

import asyncio
import time
import functools
from typing import Callable, Any, Optional, Type, Tuple
import random

from app.utils.logging import logger


def retry_with_backoff(
    max_retries: int = 3,
    base_delay: float = 2.0,
    max_delay: float = 60.0,
    exponential_base: float = 2.0,
    jitter: bool = True,
    exceptions: Tuple[Type[Exception], ...] = (Exception,)
):
    """
    Decorator for retrying async functions with exponential backoff.
    
    Args:
        max_retries: Maximum number of retry attempts
        base_delay: Initial delay in seconds
        max_delay: Maximum delay in seconds
        exponential_base: Base for exponential backoff calculation
        jitter: Add random jitter to prevent thundering herd
        exceptions: Tuple of exception types to catch and retry
        
    Returns:
        Decorated function with retry logic
        
    Example:
        @retry_with_backoff(max_retries=3, base_delay=2.0)
        async def call_api():
            return await some_api_call()
    """
    def decorator(func: Callable) -> Callable:
        @functools.wraps(func)
        async def wrapper(*args, **kwargs) -> Any:
            last_exception = None
            
            for attempt in range(max_retries + 1):
                try:
                    # Attempt the function call
                    result = await func(*args, **kwargs)
                    
                    # Log success if this was a retry
                    if attempt > 0:
                        logger.info(
                            f"{func.__name__} succeeded on attempt {attempt + 1}/{max_retries + 1}"
                        )
                    
                    return result
                    
                except exceptions as e:
                    last_exception = e
                    
                    # If this was the last attempt, raise the exception
                    if attempt == max_retries:
                        logger.error(
                            f"{func.__name__} failed after {max_retries + 1} attempts: {str(e)}",
                            exc_info=True
                        )
                        raise
                    
                    # Calculate delay with exponential backoff
                    delay = min(
                        base_delay * (exponential_base ** attempt),
                        max_delay
                    )
                    
                    # Add jitter to prevent thundering herd
                    if jitter:
                        delay = delay * (0.5 + random.random())
                    
                    logger.warning(
                        f"{func.__name__} failed on attempt {attempt + 1}/{max_retries + 1}: {str(e)}. "
                        f"Retrying in {delay:.2f} seconds..."
                    )
                    
                    # Wait before retrying
                    await asyncio.sleep(delay)
            
            # This should never be reached, but just in case
            raise last_exception
        
        return wrapper
    return decorator


def retry_sync(
    max_retries: int = 3,
    base_delay: float = 2.0,
    max_delay: float = 60.0,
    exponential_base: float = 2.0,
    jitter: bool = True,
    exceptions: Tuple[Type[Exception], ...] = (Exception,)
):
    """
    Decorator for retrying synchronous functions with exponential backoff.
    
    Args:
        max_retries: Maximum number of retry attempts
        base_delay: Initial delay in seconds
        max_delay: Maximum delay in seconds
        exponential_base: Base for exponential backoff calculation
        jitter: Add random jitter to prevent thundering herd
        exceptions: Tuple of exception types to catch and retry
        
    Returns:
        Decorated function with retry logic
        
    Example:
        @retry_sync(max_retries=3, base_delay=2.0)
        def call_api():
            return some_api_call()
    """
    def decorator(func: Callable) -> Callable:
        @functools.wraps(func)
        def wrapper(*args, **kwargs) -> Any:
            last_exception = None
            
            for attempt in range(max_retries + 1):
                try:
                    # Attempt the function call
                    result = func(*args, **kwargs)
                    
                    # Log success if this was a retry
                    if attempt > 0:
                        logger.info(
                            f"{func.__name__} succeeded on attempt {attempt + 1}/{max_retries + 1}"
                        )
                    
                    return result
                    
                except exceptions as e:
                    last_exception = e
                    
                    # If this was the last attempt, raise the exception
                    if attempt == max_retries:
                        logger.error(
                            f"{func.__name__} failed after {max_retries + 1} attempts: {str(e)}",
                            exc_info=True
                        )
                        raise
                    
                    # Calculate delay with exponential backoff
                    delay = min(
                        base_delay * (exponential_base ** attempt),
                        max_delay
                    )
                    
                    # Add jitter to prevent thundering herd
                    if jitter:
                        delay = delay * (0.5 + random.random())
                    
                    logger.warning(
                        f"{func.__name__} failed on attempt {attempt + 1}/{max_retries + 1}: {str(e)}. "
                        f"Retrying in {delay:.2f} seconds..."
                    )
                    
                    # Wait before retrying
                    time.sleep(delay)
            
            # This should never be reached, but just in case
            raise last_exception
        
        return wrapper
    return decorator


async def retry_operation(
    operation: Callable,
    max_retries: int = 3,
    base_delay: float = 2.0,
    operation_name: str = "operation",
    **kwargs
) -> Any:
    """
    Utility function to retry an async operation with exponential backoff.
    Use when you can't use the decorator.
    
    Args:
        operation: Async function to retry
        max_retries: Maximum number of retry attempts
        base_delay: Initial delay in seconds
        operation_name: Name for logging
        **kwargs: Arguments to pass to the operation
        
    Returns:
        Result of the operation
        
    Example:
        result = await retry_operation(
            lambda: client.call_api(),
            max_retries=3,
            operation_name="API call"
        )
    """
    last_exception = None
    
    for attempt in range(max_retries + 1):
        try:
            result = await operation(**kwargs)
            
            if attempt > 0:
                logger.info(f"{operation_name} succeeded on attempt {attempt + 1}")
            
            return result
            
        except Exception as e:
            last_exception = e
            
            if attempt == max_retries:
                logger.error(f"{operation_name} failed after {max_retries + 1} attempts: {str(e)}")
                raise
            
            delay = base_delay * (2 ** attempt)
            logger.warning(
                f"{operation_name} failed on attempt {attempt + 1}. "
                f"Retrying in {delay:.2f} seconds..."
            )
            
            await asyncio.sleep(delay)
    
    raise last_exception


def calculate_backoff_delay(
    attempt: int,
    base_delay: float = 2.0,
    max_delay: float = 60.0,
    exponential_base: float = 2.0,
    jitter: bool = True
) -> float:
    """
    Calculate backoff delay for a given attempt.
    Useful for manual retry implementations.
    
    Args:
        attempt: Current attempt number (0-indexed)
        base_delay: Base delay in seconds
        max_delay: Maximum delay in seconds
        exponential_base: Base for exponential calculation
        jitter: Add random jitter
        
    Returns:
        Delay in seconds
        
    Example:
        for attempt in range(max_retries):
            try:
                result = call_api()
                break
            except Exception:
                delay = calculate_backoff_delay(attempt)
                time.sleep(delay)
    """
    # Calculate exponential delay
    delay = min(
        base_delay * (exponential_base ** attempt),
        max_delay
    )
    
    # Add jitter (randomize between 50% and 100% of calculated delay)
    if jitter:
        delay = delay * (0.5 + random.random())
    
    return delay


class RetryableError(Exception):
    """
    Exception that indicates an operation should be retried.
    Use to explicitly signal retryable failures.
    """
    pass


class NonRetryableError(Exception):
    """
    Exception that indicates an operation should NOT be retried.
    Use to explicitly signal permanent failures.
    """
    pass


def is_retryable_error(exception: Exception) -> bool:
    """
    Determine if an exception is retryable.
    
    Args:
        exception: Exception to check
        
    Returns:
        True if the exception should trigger a retry
        
    Example:
        try:
            call_api()
        except Exception as e:
            if is_retryable_error(e):
                # Retry
            else:
                # Don't retry
    """
    # Always retry RetryableError
    if isinstance(exception, RetryableError):
        return True
    
    # Never retry NonRetryableError
    if isinstance(exception, NonRetryableError):
        return False
    
    # Check for common retryable HTTP errors
    if hasattr(exception, 'response'):
        status_code = getattr(exception.response, 'status_code', None)
        if status_code:
            # Retry on 5xx (server errors) and some 4xx (rate limiting, timeout)
            retryable_codes = {500, 502, 503, 504, 408, 429}
            return status_code in retryable_codes
    
    # Check exception type
    exception_name = type(exception).__name__
    retryable_exceptions = {
        'TimeoutError',
        'ConnectionError',
        'ConnectTimeout',
        'ReadTimeout',
        'HTTPError',  # Will be further checked by status code
    }
    
    return exception_name in retryable_exceptions