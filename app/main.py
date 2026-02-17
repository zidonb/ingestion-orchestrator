"""
Ingestion/Orchestration Microservice - Main Application
Coordinates document ingestion pipeline for tax rulings.
"""

from fastapi import FastAPI, HTTPException, Request, Depends, Query
from fastapi.responses import JSONResponse
from contextlib import asynccontextmanager
from typing import Optional, List
import uuid
from datetime import datetime

from app.config import settings
from app.models import (
    Job,
    JobStatus,
    GCSEvent,
    ManualIngestionRequest,
    JobListResponse,
    CallbackRequest
)
from app.database import get_db
from app.services.job_service import JobService
from app.services.gcs_service import GCSService
from app.services.chunking_client import ChunkingClient
from app.services.indexing_client import IndexingClient
from app.utils.logging import logger


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Startup and shutdown events"""
    logger.info("Starting Ingestion Orchestrator service...")
    logger.info(f"Upload bucket: {settings.UPLOAD_BUCKET}")
    logger.info(f"Completed bucket: {settings.COMPLETED_BUCKET}")
    logger.info(f"Failed bucket: {settings.FAILED_BUCKET}")
    yield
    logger.info("Shutting down Ingestion Orchestrator service...")


app = FastAPI(
    title="Ingestion Orchestrator",
    description="Coordinates document ingestion pipeline for tax rulings",
    version="1.0.0",
    lifespan=lifespan
)


# Dependency injection
def get_job_service() -> JobService:
    db = get_db()
    return JobService(db)


def get_gcs_service() -> GCSService:
    return GCSService()


def get_chunking_client() -> ChunkingClient:
    return ChunkingClient(settings.CHUNKING_SERVICE_URL)


def get_indexing_client() -> IndexingClient:
    return IndexingClient(settings.INDEXING_SERVICE_URL)


@app.get("/health")
async def health_check():
    """Health check endpoint"""
    return {
        "status": "healthy",
        "service": "ingestion-orchestrator",
        "timestamp": datetime.utcnow().isoformat()
    }


@app.post("/webhook/gcs-event")
async def gcs_event_webhook(
    request: Request,
    job_service: JobService = Depends(get_job_service),
    gcs_service: GCSService = Depends(get_gcs_service),
    chunking_client: ChunkingClient = Depends(get_chunking_client),
    indexing_client: IndexingClient = Depends(get_indexing_client)
):
    """
    Receive GCS event notifications from Pub/Sub.
    Automatic trigger for the ingestion pipeline.
    """
    try:
        # Parse Pub/Sub message
        body = await request.json()
        logger.info(f"Received GCS event: {body}")
        
        # Extract GCS event data from Pub/Sub message
        if "message" not in body:
            raise HTTPException(status_code=400, detail="Invalid Pub/Sub message format")
        
        message = body["message"]
        
        # Decode and parse the message data
        import base64
        import json
        data = json.loads(base64.b64decode(message["data"]).decode("utf-8"))
        
        bucket_name = data.get("bucket")
        object_name = data.get("name")
        generation = data.get("generation")
        
        if not bucket_name or not object_name:
            raise HTTPException(status_code=400, detail="Missing bucket or object name")
        
        # Only process files from the upload bucket
        if bucket_name != settings.UPLOAD_BUCKET:
            logger.info(f"Ignoring event from bucket: {bucket_name}")
            return {"status": "ignored", "reason": "not upload bucket"}
        
        gcs_uri = f"gs://{bucket_name}/{object_name}"
        logger.info(f"Processing new file: {gcs_uri}")
        
        # Check for existing job (idempotency)
        existing_job = job_service.get_job_by_file(gcs_uri, generation)
        if existing_job:
            if existing_job.status == JobStatus.COMPLETED:
                logger.info(f"File already processed: {gcs_uri}")
                return {"status": "skipped", "job_id": existing_job.job_id, "reason": "already completed"}
            elif existing_job.status == JobStatus.PROCESSING:
                logger.info(f"File already being processed: {gcs_uri}")
                return {"status": "in_progress", "job_id": existing_job.job_id}
        
        # Validate file
        validation_result = gcs_service.validate_file(bucket_name, object_name)
        if not validation_result["valid"]:
            logger.warning(f"File validation failed: {validation_result['error']}")
            return {"status": "rejected", "reason": validation_result["error"]}
        
        # Create ingestion job
        job_id = str(uuid.uuid4())
        job = job_service.create_job(
            job_id=job_id,
            file_path=gcs_uri,
            file_generation=generation
        )
        
        logger.info(f"Created job {job_id} for file {gcs_uri}")
        
        # Process asynchronously (fire and forget)
        # In production, consider using a task queue (Cloud Tasks, Celery, etc.)
        import asyncio
        asyncio.create_task(
            process_ingestion(
                job_id, 
                gcs_uri, 
                job_service, 
                gcs_service, 
                chunking_client, 
                indexing_client
            )
        )
        
        return {"status": "accepted", "job_id": job_id}
        
    except Exception as e:
        logger.error(f"Error processing GCS event: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/ingestions")
async def create_manual_ingestion(
    request: ManualIngestionRequest,
    job_service: JobService = Depends(get_job_service),
    gcs_service: GCSService = Depends(get_gcs_service),
    chunking_client: ChunkingClient = Depends(get_chunking_client),
    indexing_client: IndexingClient = Depends(get_indexing_client)
):
    """
    Manual trigger for ingestion.
    Use for re-processing existing documents or bulk imports.
    """
    try:
        gcs_uri = request.gcs_uri
        logger.info(f"Manual ingestion requested for: {gcs_uri}")
        
        # Parse GCS URI
        if not gcs_uri.startswith("gs://"):
            raise HTTPException(status_code=400, detail="Invalid GCS URI format")
        
        parts = gcs_uri[5:].split("/", 1)
        if len(parts) != 2:
            raise HTTPException(status_code=400, detail="Invalid GCS URI format")
        
        bucket_name, object_name = parts
        
        # Validate file exists
        validation_result = gcs_service.validate_file(bucket_name, object_name)
        if not validation_result["valid"]:
            raise HTTPException(status_code=400, detail=validation_result["error"])
        
        # Create ingestion job
        job_id = str(uuid.uuid4())
        job = job_service.create_job(
            job_id=job_id,
            file_path=gcs_uri,
            file_generation=validation_result.get("generation")
        )
        
        logger.info(f"Created manual job {job_id} for file {gcs_uri}")
        
        # Process asynchronously
        import asyncio
        asyncio.create_task(
            process_ingestion(
                job_id, 
                gcs_uri, 
                job_service, 
                gcs_service, 
                chunking_client, 
                indexing_client
            )
        )
        
        return {"status": "accepted", "job_id": job_id}
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error creating manual ingestion: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/ingestions")
async def list_jobs(
    status: Optional[str] = Query(None, description="Filter by status"),
    limit: int = Query(100, ge=1, le=1000, description="Maximum number of results"),
    job_service: JobService = Depends(get_job_service)
) -> JobListResponse:
    """
    List all ingestion jobs with optional filtering.
    Used for monitoring dashboards and debugging.
    """
    try:
        jobs = job_service.list_jobs(status=status, limit=limit)
        return JobListResponse(jobs=jobs, total=len(jobs))
    except Exception as e:
        logger.error(f"Error listing jobs: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/ingestions/{job_id}")
async def get_job_status(
    job_id: str,
    job_service: JobService = Depends(get_job_service)
) -> Job:
    """
    Get status of a specific ingestion job.
    Used by frontend/UI to display processing status.
    """
    try:
        job = job_service.get_job(job_id)
        if not job:
            raise HTTPException(status_code=404, detail=f"Job {job_id} not found")
        return job
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error getting job status: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/ingestions/{job_id}/callback")
async def chunking_callback(
    job_id: str,
    callback: CallbackRequest,
    job_service: JobService = Depends(get_job_service),
    gcs_service: GCSService = Depends(get_gcs_service),
    indexing_client: IndexingClient = Depends(get_indexing_client)
):
    """
    Async callback from chunking service.
    Called when chunking service completes processing.
    """
    try:
        logger.info(f"Received callback for job {job_id}: {callback.status}")
        
        job = job_service.get_job(job_id)
        if not job:
            raise HTTPException(status_code=404, detail=f"Job {job_id} not found")
        
        if callback.status == "success":
            # Update job status
            job_service.update_job_status(
                job_id,
                JobStatus.COMPLETED,
                error_details=None
            )
            
            # Move file to completed bucket
            source_bucket, source_object = job.file_path[5:].split("/", 1)
            gcs_service.move_file(
                source_bucket,
                source_object,
                settings.COMPLETED_BUCKET,
                source_object
            )
            
            # Trigger indexing
            try:
                indexing_client.index_document(job_id, job.file_path, callback.chunks)
                logger.info(f"Indexing triggered for job {job_id}")
            except Exception as e:
                logger.error(f"Indexing failed for job {job_id}: {str(e)}")
                # Don't fail the whole job if indexing fails
            
            logger.info(f"Job {job_id} completed successfully")
            
        else:
            # Handle failure
            job_service.update_job_status(
                job_id,
                JobStatus.FAILED,
                error_details=callback.error
            )
            
            # Move file to failed bucket
            source_bucket, source_object = job.file_path[5:].split("/", 1)
            gcs_service.move_file(
                source_bucket,
                source_object,
                settings.FAILED_BUCKET,
                source_object
            )
            
            logger.error(f"Job {job_id} failed: {callback.error}")
        
        return {"status": "acknowledged"}
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error processing callback: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/ingestions/{job_id}/retry")
async def retry_job(
    job_id: str,
    job_service: JobService = Depends(get_job_service),
    gcs_service: GCSService = Depends(get_gcs_service),
    chunking_client: ChunkingClient = Depends(get_chunking_client),
    indexing_client: IndexingClient = Depends(get_indexing_client)
):
    """
    Retry a failed ingestion job.
    """
    try:
        job = job_service.get_job(job_id)
        if not job:
            raise HTTPException(status_code=404, detail=f"Job {job_id} not found")
        
        if job.status != JobStatus.FAILED:
            raise HTTPException(
                status_code=400, 
                detail=f"Can only retry failed jobs. Current status: {job.status}"
            )
        
        # Check retry limit
        if job.retry_count >= settings.MAX_RETRY_ATTEMPTS:
            raise HTTPException(
                status_code=400,
                detail=f"Maximum retry attempts ({settings.MAX_RETRY_ATTEMPTS}) exceeded"
            )
        
        # Increment retry count and reset status
        job_service.increment_retry(job_id)
        job_service.update_job_status(job_id, JobStatus.PENDING)
        
        logger.info(f"Retrying job {job_id} (attempt {job.retry_count + 1})")
        
        # Process asynchronously
        import asyncio
        asyncio.create_task(
            process_ingestion(
                job_id, 
                job.file_path, 
                job_service, 
                gcs_service, 
                chunking_client, 
                indexing_client
            )
        )
        
        return {"status": "retry_initiated", "job_id": job_id}
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error retrying job: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


async def process_ingestion(
    job_id: str,
    gcs_uri: str,
    job_service: JobService,
    gcs_service: GCSService,
    chunking_client: ChunkingClient,
    indexing_client: IndexingClient
):
    """
    Core ingestion processing logic.
    Called asynchronously from webhook and manual ingestion endpoints.
    """
    try:
        # Update status to processing
        job_service.update_job_status(job_id, JobStatus.PROCESSING)
        
        logger.info(f"Starting processing for job {job_id}")
        
        # Call chunking service
        result = await chunking_client.chunk_document(job_id, gcs_uri)
        
        if result["status"] == "success":
            # Update job status
            job_service.update_job_status(job_id, JobStatus.COMPLETED)
            
            # Move file to completed bucket
            bucket_name, object_name = gcs_uri[5:].split("/", 1)
            gcs_service.move_file(
                bucket_name,
                object_name,
                settings.COMPLETED_BUCKET,
                object_name
            )
            
            # Trigger indexing
            try:
                await indexing_client.index_document(job_id, gcs_uri, result.get("chunks"))
                logger.info(f"Indexing completed for job {job_id}")
            except Exception as e:
                logger.error(f"Indexing failed for job {job_id}: {str(e)}")
                # Don't fail the whole job if indexing fails
            
            logger.info(f"Job {job_id} completed successfully")
            
        else:
            # Handle failure
            error_msg = result.get("error", "Unknown error from chunking service")
            job_service.update_job_status(
                job_id,
                JobStatus.FAILED,
                error_details=error_msg
            )
            
            # Move file to failed bucket
            bucket_name, object_name = gcs_uri[5:].split("/", 1)
            gcs_service.move_file(
                bucket_name,
                object_name,
                settings.FAILED_BUCKET,
                object_name
            )
            
            logger.error(f"Job {job_id} failed: {error_msg}")
            
    except Exception as e:
        logger.error(f"Error processing job {job_id}: {str(e)}", exc_info=True)
        
        # Update job status to failed
        job_service.update_job_status(
            job_id,
            JobStatus.FAILED,
            error_details=str(e)
        )
        
        # Move file to failed bucket
        try:
            bucket_name, object_name = gcs_uri[5:].split("/", 1)
            gcs_service.move_file(
                bucket_name,
                object_name,
                settings.FAILED_BUCKET,
                object_name
            )
        except Exception as move_error:
            logger.error(f"Failed to move file to failed bucket: {str(move_error)}")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8080)