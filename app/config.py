"""
Configuration management for Ingestion Orchestrator.
Loads settings from environment variables with sensible defaults.
"""

from pydantic_settings import BaseSettings
from typing import Optional


class Settings(BaseSettings):
    """Application settings loaded from environment variables"""
    
    # GCS Bucket Configuration
    UPLOAD_BUCKET: str = "ai-infra-project-485108-temp-data-a"
    COMPLETED_BUCKET: str = "tax-rulings-completed"
    FAILED_BUCKET: str = "tax-rulings-failed"
    
    # Service URLs
    CHUNKING_SERVICE_URL: str = "https://chunking-service.run.app"
    INDEXING_SERVICE_URL: Optional[str] = None  # Optional, may not be used initially
    
    # Retry Configuration
    MAX_RETRY_ATTEMPTS: int = 3
    RETRY_BACKOFF_BASE: float = 2.0  # Exponential backoff: 2^n seconds
    
    # File Validation
    SUPPORTED_FILE_TYPES: list[str] = [".pdf", ".docx", ".doc"]
    MAX_FILE_SIZE_MB: int = 100
    
    # Database Configuration
    USE_FIRESTORE: bool = True  # True for Firestore, False for Cloud SQL
    
    # Firestore settings
    FIRESTORE_PROJECT_ID: Optional[str] = None  # Auto-detected if None
    FIRESTORE_COLLECTION: str = "ingestion_jobs"
    
    # Cloud SQL settings (if USE_FIRESTORE = False)
    DB_HOST: Optional[str] = None
    DB_PORT: int = 5432
    DB_NAME: Optional[str] = None
    DB_USER: Optional[str] = None
    DB_PASSWORD: Optional[str] = None
    
    # Google Cloud Project
    GCP_PROJECT_ID: Optional[str] = None  # Auto-detected if running on GCP
    
    # Logging
    LOG_LEVEL: str = "INFO"  # DEBUG, INFO, WARNING, ERROR, CRITICAL
    
    # Authentication
    PUBSUB_VERIFICATION_TOKEN: Optional[str] = None  # For verifying Pub/Sub messages
    
    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"
        case_sensitive = True


# Global settings instance
settings = Settings()