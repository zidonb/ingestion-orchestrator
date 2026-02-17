"""
Chunking Client - HTTP client for chunking microservice.
Handles communication with the document chunking service.
"""

import httpx
from typing import Dict, Any, Optional, List
import asyncio

from app.config import settings
from app.utils.logging import logger
from app.utils.retry import retry_with_backoff
from app.models import ChunkingServiceRequest, ChunkingServiceResponse


class ChunkingClient:
    """Client for chunking microservice"""
    
    def __init__(self, service_url: str):
        """
        Initialize chunking client.
        
        Args:
            service_url: Base URL of chunking service
        """
        self.service_url = service_url.rstrip('/')
        self.timeout = httpx.Timeout(300.0, connect=10.0)  # 5 min timeout for chunking, 10s for connect
        logger.info(f"Chunking client initialized with URL: {self.service_url}")
    
    async def chunk_document(
        self, 
        job_id: str, 
        gcs_uri: str,
        callback_url: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Send document to chunking service for processing.
        
        Args:
            job_id: Job ID for tracking
            gcs_uri: GCS URI of document to chunk
            callback_url: Optional callback URL for async processing
            
        Returns:
            Dict with status, chunks (if sync), or acknowledgment (if async)
        """
        endpoint = f"{self.service_url}/chunk"
        
        request_data = ChunkingServiceRequest(
            job_id=job_id,
            gcs_uri=gcs_uri,
            callback_url=callback_url
        )
        
        logger.info(f"Sending chunk request for job {job_id} to {endpoint}")
        
        try:
            # Use retry logic for transient failures
            response_data = await self._make_request_with_retry(
                endpoint,
                request_data.model_dump()
            )
            
            logger.info(f"Chunking service response for job {job_id}: {response_data.get('status')}")
            return response_data
            
        except Exception as e:
            logger.error(f"Error calling chunking service for job {job_id}: {str(e)}", exc_info=True)
            return {
                "status": "failure",
                "job_id": job_id,
                "error": f"Failed to communicate with chunking service: {str(e)}",
                "chunks": None
            }
    
    @retry_with_backoff(max_retries=3, base_delay=2.0)
    async def _make_request_with_retry(self, endpoint: str, data: Dict) -> Dict[str, Any]:
        """
        Make HTTP request with retry logic.
        Decorated with retry_with_backoff for exponential backoff.
        
        Args:
            endpoint: Full endpoint URL
            data: Request payload
            
        Returns:
            Response data as dict
            
        Raises:
            Exception if all retries fail
        """
        async with httpx.AsyncClient(timeout=self.timeout) as client:
            response = await client.post(
                endpoint,
                json=data,
                headers={
                    "Content-Type": "application/json",
                    "User-Agent": "IngestionOrchestrator/1.0"
                }
            )
            
            # Raise exception for HTTP errors (4xx, 5xx)
            response.raise_for_status()
            
            return response.json()
    
    async def check_service_health(self) -> bool:
        """
        Check if chunking service is healthy.
        
        Returns:
            True if service is healthy, False otherwise
        """
        health_endpoint = f"{self.service_url}/health"
        
        try:
            async with httpx.AsyncClient(timeout=httpx.Timeout(5.0)) as client:
                response = await client.get(health_endpoint)
                
                if response.status_code == 200:
                    logger.info(f"Chunking service is healthy: {health_endpoint}")
                    return True
                else:
                    logger.warning(f"Chunking service health check failed with status {response.status_code}")
                    return False
                    
        except Exception as e:
            logger.error(f"Chunking service health check failed: {str(e)}")
            return False
    
    def chunk_document_sync(
        self, 
        job_id: str, 
        gcs_uri: str
    ) -> Dict[str, Any]:
        """
        Synchronous wrapper for chunk_document.
        Use when calling from non-async context.
        
        Args:
            job_id: Job ID for tracking
            gcs_uri: GCS URI of document
            
        Returns:
            Response dict
        """
        return asyncio.run(self.chunk_document(job_id, gcs_uri))
    
    async def get_chunk_status(self, job_id: str) -> Optional[Dict[str, Any]]:
        """
        Get status of a chunking job (if chunking service supports it).
        
        Args:
            job_id: Job ID to check
            
        Returns:
            Status dict or None if not available
        """
        endpoint = f"{self.service_url}/status/{job_id}"
        
        try:
            async with httpx.AsyncClient(timeout=httpx.Timeout(10.0)) as client:
                response = await client.get(endpoint)
                
                if response.status_code == 200:
                    return response.json()
                elif response.status_code == 404:
                    logger.warning(f"Chunking job {job_id} not found")
                    return None
                else:
                    logger.warning(f"Unexpected status code {response.status_code} for job {job_id}")
                    return None
                    
        except httpx.HTTPStatusError as e:
            logger.warning(f"HTTP error getting chunk status for job {job_id}: {e.response.status_code}")
            return None
        except Exception as e:
            logger.error(f"Error getting chunk status for job {job_id}: {str(e)}")
            return None