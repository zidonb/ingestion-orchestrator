"""
Job Service - Business logic for job management.
Handles job CRUD operations and state transitions.
"""

from typing import Optional, List
from datetime import datetime
import uuid

from app.models import Job, JobStatus
from app.database import DatabaseInterface
from app.utils.logging import logger


class JobService:
    """Service for managing ingestion jobs"""
    
    def __init__(self, db: DatabaseInterface):
        """
        Initialize job service.
        
        Args:
            db: Database interface implementation
        """
        self.db = db
        logger.info("Job service initialized")
    
    def create_job(
        self,
        job_id: str,
        file_path: str,
        file_generation: Optional[str] = None
    ) -> Job:
        """
        Create a new ingestion job.
        
        Args:
            job_id: Unique job identifier (UUID)
            file_path: GCS URI of the file
            file_generation: GCS file generation/version for idempotency
            
        Returns:
            Created Job object
        """
        job = Job(
            job_id=job_id,
            file_path=file_path,
            file_generation=file_generation,
            status=JobStatus.PENDING,
            created_at=datetime.utcnow(),
            updated_at=datetime.utcnow(),
            completed_at=None,
            error_details=None,
            retry_count=0
        )
        
        created_job = self.db.create_job(job)
        logger.info(f"Created job {job_id} for file {file_path}")
        
        return created_job
    
    def get_job(self, job_id: str) -> Optional[Job]:
        """
        Get a job by ID.
        
        Args:
            job_id: Job identifier
            
        Returns:
            Job object or None if not found
        """
        job = self.db.get_job(job_id)
        
        if job:
            logger.debug(f"Retrieved job {job_id} with status {job.status}")
        else:
            logger.warning(f"Job {job_id} not found")
        
        return job
    
    def get_job_by_file(
        self,
        file_path: str,
        generation: Optional[str] = None
    ) -> Optional[Job]:
        """
        Get a job by file path and generation (for idempotency).
        
        Args:
            file_path: GCS URI of the file
            generation: GCS file generation/version
            
        Returns:
            Job object or None if not found
        """
        job = self.db.get_job_by_file(file_path, generation)
        
        if job:
            logger.debug(f"Found existing job {job.job_id} for file {file_path}")
        
        return job
    
    def update_job_status(
        self,
        job_id: str,
        status: JobStatus,
        error_details: Optional[str] = None
    ) -> Optional[Job]:
        """
        Update job status.
        
        Args:
            job_id: Job identifier
            status: New status
            error_details: Error message (if status is FAILED)
            
        Returns:
            Updated Job object or None if not found
        """
        job = self.db.get_job(job_id)
        
        if not job:
            logger.error(f"Cannot update status: Job {job_id} not found")
            return None
        
        old_status = job.status
        job.status = status
        job.updated_at = datetime.utcnow()
        
        # Set completed_at timestamp when job completes (success or failure)
        if status in [JobStatus.COMPLETED, JobStatus.FAILED]:
            job.completed_at = datetime.utcnow()
        
        # Store error details if provided
        if error_details:
            job.error_details = error_details
        
        updated_job = self.db.update_job(job)
        
        logger.info(f"Job {job_id} status updated: {old_status} -> {status}")
        
        if error_details:
            logger.error(f"Job {job_id} error: {error_details}")
        
        return updated_job
    
    def increment_retry(self, job_id: str) -> Optional[Job]:
        """
        Increment retry count for a job.
        
        Args:
            job_id: Job identifier
            
        Returns:
            Updated Job object or None if not found
        """
        job = self.db.get_job(job_id)
        
        if not job:
            logger.error(f"Cannot increment retry: Job {job_id} not found")
            return None
        
        job.retry_count += 1
        job.updated_at = datetime.utcnow()
        
        updated_job = self.db.update_job(job)
        
        logger.info(f"Job {job_id} retry count incremented to {job.retry_count}")
        
        return updated_job
    
    def list_jobs(
        self,
        status: Optional[str] = None,
        limit: int = 100
    ) -> List[Job]:
        """
        List jobs with optional filtering.
        
        Args:
            status: Filter by status (optional)
            limit: Maximum number of results
            
        Returns:
            List of Job objects
        """
        jobs = self.db.list_jobs(status=status, limit=limit)
        
        logger.info(f"Listed {len(jobs)} jobs" + (f" with status {status}" if status else ""))
        
        return jobs
    
    def get_job_statistics(self) -> dict:
        """
        Get statistics about jobs.
        Useful for monitoring dashboards.
        
        Returns:
            Dict with job statistics
        """
        all_jobs = self.db.list_jobs(limit=10000)  # Get a large sample
        
        stats = {
            "total": len(all_jobs),
            "pending": sum(1 for job in all_jobs if job.status == JobStatus.PENDING),
            "processing": sum(1 for job in all_jobs if job.status == JobStatus.PROCESSING),
            "completed": sum(1 for job in all_jobs if job.status == JobStatus.COMPLETED),
            "failed": sum(1 for job in all_jobs if job.status == JobStatus.FAILED),
        }
        
        # Calculate success rate
        if stats["completed"] + stats["failed"] > 0:
            stats["success_rate"] = stats["completed"] / (stats["completed"] + stats["failed"]) * 100
        else:
            stats["success_rate"] = 0.0
        
        logger.info(f"Job statistics: {stats}")
        
        return stats
    
    def delete_job(self, job_id: str) -> bool:
        """
        Delete a job (use with caution - for cleanup/testing only).
        
        Args:
            job_id: Job identifier
            
        Returns:
            True if deleted, False if not found
        """
        job = self.db.get_job(job_id)
        
        if not job:
            logger.warning(f"Cannot delete: Job {job_id} not found")
            return False
        
        # Note: This assumes the database interface has a delete method
        # You may need to implement this in database.py if needed
        logger.warning(f"Deleting job {job_id} - this should only be used for cleanup")
        
        # For now, we don't implement actual deletion as it's not in the spec
        # Jobs should generally be kept for audit trail
        logger.error("Job deletion not implemented - jobs should be kept for audit trail")
        
        return False
    
    def can_retry(self, job_id: str, max_retries: int) -> bool:
        """
        Check if a job can be retried.
        
        Args:
            job_id: Job identifier
            max_retries: Maximum allowed retries
            
        Returns:
            True if job can be retried, False otherwise
        """
        job = self.db.get_job(job_id)
        
        if not job:
            logger.error(f"Cannot check retry: Job {job_id} not found")
            return False
        
        # Can only retry failed jobs
        if job.status != JobStatus.FAILED:
            logger.info(f"Job {job_id} cannot be retried - status is {job.status}")
            return False
        
        # Check retry limit
        if job.retry_count >= max_retries:
            logger.info(f"Job {job_id} has reached maximum retries ({max_retries})")
            return False
        
        logger.info(f"Job {job_id} can be retried (attempt {job.retry_count + 1}/{max_retries})")
        return True
    
    def get_recent_failures(self, limit: int = 10) -> List[Job]:
        """
        Get recent failed jobs for monitoring/alerting.
        
        Args:
            limit: Maximum number of results
            
        Returns:
            List of failed jobs
        """
        failed_jobs = self.db.list_jobs(status=JobStatus.FAILED.value, limit=limit)
        
        logger.info(f"Retrieved {len(failed_jobs)} recent failures")
        
        return failed_jobs
    
    def get_stuck_jobs(self, max_age_hours: int = 24) -> List[Job]:
        """
        Get jobs that have been processing for too long (possibly stuck).
        
        Args:
            max_age_hours: Maximum age in hours for processing jobs
            
        Returns:
            List of potentially stuck jobs
        """
        processing_jobs = self.db.list_jobs(status=JobStatus.PROCESSING.value, limit=1000)
        
        from datetime import timedelta
        cutoff_time = datetime.utcnow() - timedelta(hours=max_age_hours)
        
        stuck_jobs = [
            job for job in processing_jobs
            if job.updated_at < cutoff_time
        ]
        
        if stuck_jobs:
            logger.warning(f"Found {len(stuck_jobs)} potentially stuck jobs")
        
        return stuck_jobs