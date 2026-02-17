"""
Indexing Client - HTTP client for indexing microservice.
Handles communication with the document indexing/retrieval service.
"""

import httpx
from typing import Dict, Any, Optional, List
import asyncio

from app.config import settings
from app.utils.logging import logger
from app.utils.retry import retry_with_backoff
from app.models import IndexingServiceRequest


class IndexingClient:
    """Client for indexing microservice"""
    
    def __init__(self, service_url: Optional[str]):
        """
        Initialize indexing client.
        
        Args:
            service_url: Base URL of indexing service (can be None if not yet deployed)
        """
        self.service_url = service_url.rstrip('/') if service_url else None
        self.timeout = httpx.Timeout(120.0, connect=10.0)  # 2 min timeout for indexing, 10s for connect
        
        if self.service_url:
            logger.info(f"Indexing client initialized with URL: {self.service_url}")
        else:
            logger.warning("Indexing client initialized without service URL - indexing will be skipped")
    
    async def index_document(
        self, 
        job_id: str, 
        gcs_uri: str,
        chunks: Optional[List[Any]] = None
    ) -> Dict[str, Any]:
        """
        Send document chunks to indexing service for indexing.
        
        Args:
            job_id: Job ID for tracking
            gcs_uri: GCS URI of document
            chunks: Document chunks to index
            
        Returns:
            Dict with status and result
        """
        # Skip if indexing service URL is not configured
        if not self.service_url:
            logger.info(f"Indexing skipped for job {job_id} - no indexing service URL configured")
            return {
                "status": "skipped",
                "reason": "Indexing service URL not configured"
            }
        
        endpoint = f"{self.service_url}/index"
        
        request_data = IndexingServiceRequest(
            job_id=job_id,
            gcs_uri=gcs_uri,
            chunks=chunks or []
        )
        
        logger.info(f"Sending index request for job {job_id} to {endpoint}")
        
        try:
            # Use retry logic for transient failures
            response_data = await self._make_request_with_retry(
                endpoint,
                request_data.model_dump()
            )
            
            logger.info(f"Indexing service response for job {job_id}: {response_data.get('status')}")
            return response_data
            
        except Exception as e:
            logger.error(f"Error calling indexing service for job {job_id}: {str(e)}", exc_info=True)
            return {
                "status": "failure",
                "job_id": job_id,
                "error": f"Failed to communicate with indexing service: {str(e)}"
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
        Check if indexing service is healthy.
        
        Returns:
            True if service is healthy, False otherwise
        """
        if not self.service_url:
            logger.info("Indexing service health check skipped - no URL configured")
            return False
        
        health_endpoint = f"{self.service_url}/health"
        
        try:
            async with httpx.AsyncClient(timeout=httpx.Timeout(5.0)) as client:
                response = await client.get(health_endpoint)
                
                if response.status_code == 200:
                    logger.info(f"Indexing service is healthy: {health_endpoint}")
                    return True
                else:
                    logger.warning(f"Indexing service health check failed with status {response.status_code}")
                    return False
                    
        except Exception as e:
            logger.error(f"Indexing service health check failed: {str(e)}")
            return False
    
    def index_document_sync(
        self, 
        job_id: str, 
        gcs_uri: str,
        chunks: Optional[List[Any]] = None
    ) -> Dict[str, Any]:
        """
        Synchronous wrapper for index_document.
        Use when calling from non-async context.
        
        Args:
            job_id: Job ID for tracking
            gcs_uri: GCS URI of document
            chunks: Document chunks
            
        Returns:
            Response dict
        """
        return asyncio.run(self.index_document(job_id, gcs_uri, chunks))
    
    async def delete_document(self, job_id: str, document_id: str) -> Dict[str, Any]:
        """
        Delete a document from the index.
        
        Args:
            job_id: Job ID for tracking
            document_id: Document identifier to delete
            
        Returns:
            Dict with status
        """
        if not self.service_url:
            logger.info(f"Delete skipped for document {document_id} - no indexing service URL configured")
            return {
                "status": "skipped",
                "reason": "Indexing service URL not configured"
            }
        
        endpoint = f"{self.service_url}/delete/{document_id}"
        
        logger.info(f"Deleting document {document_id} from index")
        
        try:
            async with httpx.AsyncClient(timeout=self.timeout) as client:
                response = await client.delete(
                    endpoint,
                    headers={
                        "User-Agent": "IngestionOrchestrator/1.0"
                    }
                )
                
                response.raise_for_status()
                logger.info(f"Document {document_id} deleted from index")
                
                return response.json()
                
        except Exception as e:
            logger.error(f"Error deleting document {document_id}: {str(e)}")
            return {
                "status": "failure",
                "error": str(e)
            }
    
    async def search_documents(self, query: str, limit: int = 10) -> Dict[str, Any]:
        """
        Search indexed documents (for testing/debugging).
        
        Args:
            query: Search query
            limit: Maximum number of results
            
        Returns:
            Dict with search results
        """
        if not self.service_url:
            logger.info("Search skipped - no indexing service URL configured")
            return {
                "status": "skipped",
                "reason": "Indexing service URL not configured"
            }
        
        endpoint = f"{self.service_url}/search"
        
        try:
            async with httpx.AsyncClient(timeout=httpx.Timeout(30.0)) as client:
                response = await client.post(
                    endpoint,
                    json={"query": query, "limit": limit},
                    headers={
                        "Content-Type": "application/json",
                        "User-Agent": "IngestionOrchestrator/1.0"
                    }
                )
                
                response.raise_for_status()
                return response.json()
                
        except Exception as e:
            logger.error(f"Error searching documents: {str(e)}")
            return {
                "status": "failure",
                "error": str(e)
            }
    
    async def get_document_status(self, document_id: str) -> Optional[Dict[str, Any]]:
        """
        Get indexing status of a document.
        
        Args:
            document_id: Document identifier
            
        Returns:
            Status dict or None if not available
        """
        if not self.service_url:
            return None
        
        endpoint = f"{self.service_url}/status/{document_id}"
        
        try:
            async with httpx.AsyncClient(timeout=httpx.Timeout(10.0)) as client:
                response = await client.get(endpoint)
                
                if response.status_code == 200:
                    return response.json()
                elif response.status_code == 404:
                    logger.warning(f"Document {document_id} not found in index")
                    return None
                else:
                    logger.warning(f"Unexpected status code {response.status_code} for document {document_id}")
                    return None
                    
        except Exception as e:
            logger.error(f"Error getting document status for {document_id}: {str(e)}")
            return None