"""
Pydantic models for Ingestion Orchestrator.
Defines data structures for jobs, events, requests, and responses.
"""

from pydantic import BaseModel, Field
from typing import Optional, List, Any
from datetime import datetime
from enum import Enum


class JobStatus(str, Enum):
    """Job status enumeration"""
    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


class Job(BaseModel):
    """Ingestion job model"""
    job_id: str = Field(..., description="Unique job identifier (UUID)")
    file_path: str = Field(..., description="GCS URI of the file (gs://bucket/path)")
    file_generation: Optional[str] = Field(None, description="GCS file generation/version for idempotency")
    status: JobStatus = Field(default=JobStatus.PENDING, description="Current job status")
    created_at: datetime = Field(default_factory=datetime.utcnow, description="Job creation timestamp")
    updated_at: datetime = Field(default_factory=datetime.utcnow, description="Last update timestamp")
    completed_at: Optional[datetime] = Field(None, description="Job completion timestamp")
    error_details: Optional[str] = Field(None, description="Error message if job failed")
    retry_count: int = Field(default=0, description="Number of retry attempts")
    
    class Config:
        json_schema_extra = {
            "example": {
                "job_id": "550e8400-e29b-41d4-a716-446655440000",
                "file_path": "gs://tax-rulings-upload/ruling_2024_001.pdf",
                "file_generation": "1234567890",
                "status": "PROCESSING",
                "created_at": "2024-02-16T10:30:00Z",
                "updated_at": "2024-02-16T10:31:00Z",
                "completed_at": None,
                "error_details": None,
                "retry_count": 0
            }
        }


class GCSEvent(BaseModel):
    """GCS event notification from Pub/Sub"""
    bucket: str = Field(..., description="GCS bucket name")
    name: str = Field(..., description="Object name/path")
    generation: Optional[str] = Field(None, description="Object generation")
    metageneration: Optional[str] = Field(None, description="Object metageneration")
    timeCreated: Optional[str] = Field(None, description="Object creation time")
    updated: Optional[str] = Field(None, description="Object update time")
    
    class Config:
        json_schema_extra = {
            "example": {
                "bucket": "tax-rulings-upload",
                "name": "ruling_2024_001.pdf",
                "generation": "1234567890",
                "timeCreated": "2024-02-16T10:30:00Z"
            }
        }


class ManualIngestionRequest(BaseModel):
    """Request model for manual ingestion trigger"""
    gcs_uri: str = Field(..., description="Full GCS URI (gs://bucket/path)")
    
    class Config:
        json_schema_extra = {
            "example": {
                "gcs_uri": "gs://tax-rulings-upload/ruling_2024_001.pdf"
            }
        }


class CallbackRequest(BaseModel):
    """Callback request from chunking service"""
    status: str = Field(..., description="Processing status: 'success' or 'failure'")
    chunks: Optional[List[Any]] = Field(None, description="List of document chunks (if successful)")
    error: Optional[str] = Field(None, description="Error message (if failed)")
    metadata: Optional[dict] = Field(None, description="Additional metadata from chunking service")
    
    class Config:
        json_schema_extra = {
            "example": {
                "status": "success",
                "chunks": [
                    {"chunk_id": 1, "text": "..."},
                    {"chunk_id": 2, "text": "..."}
                ],
                "error": None,
                "metadata": {"total_chunks": 2, "processing_time_ms": 1500}
            }
        }


class JobListResponse(BaseModel):
    """Response model for listing jobs"""
    jobs: List[Job] = Field(..., description="List of jobs")
    total: int = Field(..., description="Total number of jobs returned")
    
    class Config:
        json_schema_extra = {
            "example": {
                "jobs": [
                    {
                        "job_id": "550e8400-e29b-41d4-a716-446655440000",
                        "file_path": "gs://tax-rulings-upload/ruling_2024_001.pdf",
                        "status": "COMPLETED",
                        "created_at": "2024-02-16T10:30:00Z",
                        "retry_count": 0
                    }
                ],
                "total": 1
            }
        }


class ChunkingServiceRequest(BaseModel):
    """Request to chunking service"""
    job_id: str = Field(..., description="Job ID for tracking")
    gcs_uri: str = Field(..., description="GCS URI of document to chunk")
    callback_url: Optional[str] = Field(None, description="URL for async callback")
    
    class Config:
        json_schema_extra = {
            "example": {
                "job_id": "550e8400-e29b-41d4-a716-446655440000",
                "gcs_uri": "gs://tax-rulings-upload/ruling_2024_001.pdf",
                "callback_url": "https://orchestrator.run.app/ingestions/550e8400/callback"
            }
        }


class ChunkingServiceResponse(BaseModel):
    """Response from chunking service"""
    status: str = Field(..., description="'success' or 'failure'")
    job_id: str = Field(..., description="Job ID")
    chunks: Optional[List[Any]] = Field(None, description="Document chunks")
    error: Optional[str] = Field(None, description="Error message if failed")
    
    class Config:
        json_schema_extra = {
            "example": {
                "status": "success",
                "job_id": "550e8400-e29b-41d4-a716-446655440000",
                "chunks": [{"chunk_id": 1, "text": "..."}],
                "error": None
            }
        }


class IndexingServiceRequest(BaseModel):
    """Request to indexing service"""
    job_id: str = Field(..., description="Job ID for tracking")
    gcs_uri: str = Field(..., description="GCS URI of document")
    chunks: List[Any] = Field(..., description="Document chunks to index")
    
    class Config:
        json_schema_extra = {
            "example": {
                "job_id": "550e8400-e29b-41d4-a716-446655440000",
                "gcs_uri": "gs://tax-rulings-upload/ruling_2024_001.pdf",
                "chunks": [{"chunk_id": 1, "text": "..."}]
            }
        }


class FileValidationResult(BaseModel):
    """Result of file validation"""
    valid: bool = Field(..., description="Whether file is valid")
    error: Optional[str] = Field(None, description="Validation error message")
    file_size_mb: Optional[float] = Field(None, description="File size in MB")
    file_type: Optional[str] = Field(None, description="File extension")
    generation: Optional[str] = Field(None, description="GCS file generation")
    
    class Config:
        json_schema_extra = {
            "example": {
                "valid": True,
                "error": None,
                "file_size_mb": 2.5,
                "file_type": ".pdf",
                "generation": "1234567890"
            }
        }