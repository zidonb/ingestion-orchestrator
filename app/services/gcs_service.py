"""
GCS Service - Google Cloud Storage operations.
Handles file validation, moving files between buckets, and GCS interactions.
"""

from google.cloud import storage
from typing import Dict, Optional
import os

from app.config import settings
from app.utils.logging import logger
from app.models import FileValidationResult


class GCSService:
    """Service for Google Cloud Storage operations"""
    
    def __init__(self):
        """Initialize GCS client"""
        self.client = storage.Client()
        logger.info("GCS Service initialized")
    
    def validate_file(self, bucket_name: str, object_name: str) -> Dict:
        """
        Validate a file in GCS bucket.
        Checks: file exists, file type, file size.
        
        Args:
            bucket_name: GCS bucket name
            object_name: Object path in bucket
            
        Returns:
            Dict with validation result
        """
        try:
            # Get bucket and blob
            bucket = self.client.bucket(bucket_name)
            blob = bucket.blob(object_name)
            
            # Check if file exists
            if not blob.exists():
                return {
                    "valid": False,
                    "error": f"File does not exist: gs://{bucket_name}/{object_name}"
                }
            
            # Reload blob to get metadata
            blob.reload()
            
            # Get file extension
            _, file_extension = os.path.splitext(object_name)
            file_extension = file_extension.lower()
            
            # Validate file type
            if file_extension not in settings.SUPPORTED_FILE_TYPES:
                return {
                    "valid": False,
                    "error": f"Unsupported file type: {file_extension}. Supported types: {settings.SUPPORTED_FILE_TYPES}"
                }
            
            # Get file size in MB
            file_size_mb = blob.size / (1024 * 1024)
            
            # Validate file size
            if file_size_mb > settings.MAX_FILE_SIZE_MB:
                return {
                    "valid": False,
                    "error": f"File size ({file_size_mb:.2f} MB) exceeds maximum allowed size ({settings.MAX_FILE_SIZE_MB} MB)"
                }
            
            # Check for empty files
            if blob.size == 0:
                return {
                    "valid": False,
                    "error": "File is empty (0 bytes)"
                }
            
            logger.info(f"File validation successful: gs://{bucket_name}/{object_name} ({file_size_mb:.2f} MB)")
            
            return {
                "valid": True,
                "error": None,
                "file_size_mb": file_size_mb,
                "file_type": file_extension,
                "generation": str(blob.generation)
            }
            
        except Exception as e:
            logger.error(f"Error validating file gs://{bucket_name}/{object_name}: {str(e)}")
            return {
                "valid": False,
                "error": f"Validation error: {str(e)}"
            }
    
    def move_file(
        self, 
        source_bucket_name: str, 
        source_object_name: str,
        dest_bucket_name: str,
        dest_object_name: str
    ) -> bool:
        """
        Move a file from one bucket to another.
        This is actually copy + delete since GCS doesn't have native "move".
        
        Args:
            source_bucket_name: Source bucket name
            source_object_name: Source object path
            dest_bucket_name: Destination bucket name
            dest_object_name: Destination object path
            
        Returns:
            True if successful, False otherwise
        """
        try:
            # Get source bucket and blob
            source_bucket = self.client.bucket(source_bucket_name)
            source_blob = source_bucket.blob(source_object_name)
            
            # Get destination bucket
            dest_bucket = self.client.bucket(dest_bucket_name)
            
            # Copy to destination
            source_bucket.copy_blob(
                source_blob,
                dest_bucket,
                dest_object_name
            )
            
            logger.info(f"Copied file from gs://{source_bucket_name}/{source_object_name} to gs://{dest_bucket_name}/{dest_object_name}")
            
            # Delete source file
            source_blob.delete()
            
            logger.info(f"Deleted source file: gs://{source_bucket_name}/{source_object_name}")
            logger.info(f"Successfully moved file to gs://{dest_bucket_name}/{dest_object_name}")
            
            return True
            
        except Exception as e:
            logger.error(f"Error moving file: {str(e)}", exc_info=True)
            return False
    
    def get_file_metadata(self, bucket_name: str, object_name: str) -> Optional[Dict]:
        """
        Get metadata for a file in GCS.
        
        Args:
            bucket_name: Bucket name
            object_name: Object path
            
        Returns:
            Dict with file metadata or None if error
        """
        try:
            bucket = self.client.bucket(bucket_name)
            blob = bucket.blob(object_name)
            
            if not blob.exists():
                logger.warning(f"File does not exist: gs://{bucket_name}/{object_name}")
                return None
            
            blob.reload()
            
            metadata = {
                "name": blob.name,
                "bucket": blob.bucket.name,
                "size": blob.size,
                "size_mb": blob.size / (1024 * 1024),
                "content_type": blob.content_type,
                "generation": str(blob.generation),
                "time_created": blob.time_created.isoformat() if blob.time_created else None,
                "updated": blob.updated.isoformat() if blob.updated else None,
                "md5_hash": blob.md5_hash,
                "custom_metadata": blob.metadata if blob.metadata else {}
            }
            
            return metadata
            
        except Exception as e:
            logger.error(f"Error getting file metadata: {str(e)}")
            return None
    
    def file_exists(self, bucket_name: str, object_name: str) -> bool:
        """
        Check if a file exists in GCS.
        
        Args:
            bucket_name: Bucket name
            object_name: Object path
            
        Returns:
            True if file exists, False otherwise
        """
        try:
            bucket = self.client.bucket(bucket_name)
            blob = bucket.blob(object_name)
            return blob.exists()
        except Exception as e:
            logger.error(f"Error checking file existence: {str(e)}")
            return False
    
    def delete_file(self, bucket_name: str, object_name: str) -> bool:
        """
        Delete a file from GCS.
        
        Args:
            bucket_name: Bucket name
            object_name: Object path
            
        Returns:
            True if successful, False otherwise
        """
        try:
            bucket = self.client.bucket(bucket_name)
            blob = bucket.blob(object_name)
            blob.delete()
            logger.info(f"Deleted file: gs://{bucket_name}/{object_name}")
            return True
        except Exception as e:
            logger.error(f"Error deleting file: {str(e)}")
            return False
    
    def list_files(self, bucket_name: str, prefix: Optional[str] = None, limit: int = 100) -> list:
        """
        List files in a bucket with optional prefix filter.
        
        Args:
            bucket_name: Bucket name
            prefix: Optional prefix to filter files
            limit: Maximum number of files to return
            
        Returns:
            List of file names
        """
        try:
            bucket = self.client.bucket(bucket_name)
            blobs = bucket.list_blobs(prefix=prefix, max_results=limit)
            
            file_names = [blob.name for blob in blobs]
            logger.info(f"Listed {len(file_names)} files from gs://{bucket_name}/{prefix or ''}")
            
            return file_names
            
        except Exception as e:
            logger.error(f"Error listing files: {str(e)}")
            return []