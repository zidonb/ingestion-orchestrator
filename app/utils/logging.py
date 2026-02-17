"""
Structured logging setup for Ingestion Orchestrator.
Configures logging with JSON formatting for cloud environments.
"""

import logging
import sys
import json
from datetime import datetime
from typing import Any, Dict
from pythonjsonlogger import jsonlogger

from app.config import settings


class CustomJsonFormatter(jsonlogger.JsonFormatter):
    """
    Custom JSON formatter that adds additional fields to log records.
    Compatible with Google Cloud Logging and other log aggregation systems.
    """
    
    def add_fields(self, log_record: Dict[str, Any], record: logging.LogRecord, message_dict: Dict[str, Any]) -> None:
        """
        Add custom fields to the log record.
        
        Args:
            log_record: The dictionary that will be logged
            record: The logging.LogRecord instance
            message_dict: Dictionary representation of the log message
        """
        super(CustomJsonFormatter, self).add_fields(log_record, record, message_dict)
        
        # Add timestamp in ISO format
        log_record['timestamp'] = datetime.utcnow().isoformat() + 'Z'
        
        # Add log level
        log_record['severity'] = record.levelname
        
        # Add service name
        log_record['service'] = 'ingestion-orchestrator'
        
        # Add source location
        log_record['source'] = {
            'file': record.filename,
            'line': record.lineno,
            'function': record.funcName
        }
        
        # Add exception info if present
        if record.exc_info:
            log_record['exception'] = self.formatException(record.exc_info)
        
        # Move the actual message to 'message' field (Google Cloud Logging standard)
        if 'message' not in log_record and message_dict:
            log_record['message'] = message_dict.get('message', record.getMessage())


def setup_logging() -> logging.Logger:
    """
    Setup structured logging for the application.
    
    Returns:
        Configured logger instance
    """
    # Create logger
    logger = logging.getLogger('ingestion_orchestrator')
    logger.setLevel(settings.LOG_LEVEL)
    
    # Remove existing handlers to avoid duplicates
    logger.handlers.clear()
    
    # Create console handler
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(settings.LOG_LEVEL)
    
    # Use JSON formatter for structured logging
    json_formatter = CustomJsonFormatter(
        '%(timestamp)s %(severity)s %(name)s %(message)s',
        rename_fields={
            'levelname': 'severity',
            'name': 'logger'
        }
    )
    
    console_handler.setFormatter(json_formatter)
    logger.addHandler(console_handler)
    
    # Prevent propagation to root logger
    logger.propagate = False
    
    return logger


def setup_simple_logging() -> logging.Logger:
    """
    Setup simple text-based logging (useful for local development).
    
    Returns:
        Configured logger instance
    """
    logger = logging.getLogger('ingestion_orchestrator')
    logger.setLevel(settings.LOG_LEVEL)
    
    # Remove existing handlers
    logger.handlers.clear()
    
    # Create console handler
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(settings.LOG_LEVEL)
    
    # Simple text formatter
    formatter = logging.Formatter(
        '%(asctime)s - %(name)s - %(levelname)s - %(filename)s:%(lineno)d - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )
    
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)
    
    logger.propagate = False
    
    return logger


# Determine if running in cloud environment
def is_cloud_environment() -> bool:
    """
    Check if running in a cloud environment (Cloud Run, GKE, etc.).
    
    Returns:
        True if in cloud, False otherwise
    """
    import os
    
    # Check for common cloud environment variables
    cloud_indicators = [
        'K_SERVICE',  # Cloud Run
        'KUBERNETES_SERVICE_HOST',  # GKE
        'GAE_INSTANCE',  # App Engine
    ]
    
    return any(os.getenv(indicator) for indicator in cloud_indicators)


# Initialize logger based on environment
if is_cloud_environment():
    # Use JSON logging in cloud
    logger = setup_logging()
    logger.info("Structured JSON logging initialized for cloud environment")
else:
    # Use simple logging for local development
    logger = setup_simple_logging()
    logger.info("Simple text logging initialized for local development")


# Convenience logging functions with context
def log_job_event(job_id: str, event: str, level: str = "INFO", **kwargs):
    """
    Log a job-related event with structured context.
    
    Args:
        job_id: Job identifier
        event: Event description
        level: Log level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
        **kwargs: Additional context fields
    """
    extra = {
        'job_id': job_id,
        'event': event,
        **kwargs
    }
    
    log_func = getattr(logger, level.lower())
    log_func(f"Job event: {event}", extra=extra)


def log_file_operation(operation: str, file_path: str, level: str = "INFO", **kwargs):
    """
    Log a file operation with structured context.
    
    Args:
        operation: Operation type (upload, move, delete, validate)
        file_path: GCS file path
        level: Log level
        **kwargs: Additional context fields
    """
    extra = {
        'operation': operation,
        'file_path': file_path,
        **kwargs
    }
    
    log_func = getattr(logger, level.lower())
    log_func(f"File operation: {operation}", extra=extra)


def log_service_call(service: str, endpoint: str, status: str, level: str = "INFO", **kwargs):
    """
    Log a service-to-service call with structured context.
    
    Args:
        service: Service name (chunking, indexing)
        endpoint: API endpoint
        status: Call status (success, failure)
        level: Log level
        **kwargs: Additional context fields
    """
    extra = {
        'service': service,
        'endpoint': endpoint,
        'status': status,
        **kwargs
    }
    
    log_func = getattr(logger, level.lower())
    log_func(f"Service call to {service}: {status}", extra=extra)


def log_error_with_context(error: Exception, context: Dict[str, Any], level: str = "ERROR"):
    """
    Log an error with rich context.
    
    Args:
        error: Exception instance
        context: Additional context dictionary
        level: Log level
    """
    extra = {
        'error_type': type(error).__name__,
        'error_message': str(error),
        **context
    }
    
    log_func = getattr(logger, level.lower())
    log_func(f"Error occurred: {str(error)}", extra=extra, exc_info=True)