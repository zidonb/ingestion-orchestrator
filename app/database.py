"""
Database connection and operations.
Supports both Firestore and Cloud SQL based on configuration.
"""

from typing import Optional
from abc import ABC, abstractmethod
from datetime import datetime

from app.config import settings
from app.models import Job, JobStatus
from app.utils.logging import logger


class DatabaseInterface(ABC):
    """Abstract interface for database operations"""
    
    @abstractmethod
    def create_job(self, job: Job) -> Job:
        """Create a new job"""
        pass
    
    @abstractmethod
    def get_job(self, job_id: str) -> Optional[Job]:
        """Get job by ID"""
        pass
    
    @abstractmethod
    def get_job_by_file(self, file_path: str, generation: Optional[str] = None) -> Optional[Job]:
        """Get job by file path and generation (for idempotency)"""
        pass
    
    @abstractmethod
    def update_job(self, job: Job) -> Job:
        """Update an existing job"""
        pass
    
    @abstractmethod
    def list_jobs(self, status: Optional[str] = None, limit: int = 100) -> list[Job]:
        """List jobs with optional status filter"""
        pass


class FirestoreDatabase(DatabaseInterface):
    """Firestore implementation"""
    
    def __init__(self):
        from google.cloud import firestore
        
        project_id = settings.FIRESTORE_PROJECT_ID
        self.db = firestore.Client(project=project_id)
        self.collection = self.db.collection(settings.FIRESTORE_COLLECTION)
        logger.info(f"Connected to Firestore collection: {settings.FIRESTORE_COLLECTION}")
    
    def create_job(self, job: Job) -> Job:
        """Create a new job in Firestore"""
        doc_ref = self.collection.document(job.job_id)
        doc_ref.set(job.model_dump(mode='json'))
        logger.info(f"Created job {job.job_id} in Firestore")
        return job
    
    def get_job(self, job_id: str) -> Optional[Job]:
        """Get job by ID from Firestore"""
        doc_ref = self.collection.document(job_id)
        doc = doc_ref.get()
        
        if doc.exists:
            data = doc.to_dict()
            # Convert timestamps back to datetime objects
            for field in ['created_at', 'updated_at', 'completed_at']:
                if field in data and data[field]:
                    if isinstance(data[field], str):
                        data[field] = datetime.fromisoformat(data[field].replace('Z', '+00:00'))
            return Job(**data)
        return None
    
    def get_job_by_file(self, file_path: str, generation: Optional[str] = None) -> Optional[Job]:
        """Get job by file path and generation"""
        query = self.collection.where('file_path', '==', file_path)
        
        if generation:
            query = query.where('file_generation', '==', generation)
        
        # Get the most recent matching job
        query = query.order_by('created_at', direction=firestore.Query.DESCENDING).limit(1)
        
        docs = query.stream()
        for doc in docs:
            data = doc.to_dict()
            # Convert timestamps
            for field in ['created_at', 'updated_at', 'completed_at']:
                if field in data and data[field]:
                    if isinstance(data[field], str):
                        data[field] = datetime.fromisoformat(data[field].replace('Z', '+00:00'))
            return Job(**data)
        
        return None
    
    def update_job(self, job: Job) -> Job:
        """Update an existing job in Firestore"""
        job.updated_at = datetime.utcnow()
        doc_ref = self.collection.document(job.job_id)
        doc_ref.set(job.model_dump(mode='json'), merge=True)
        logger.info(f"Updated job {job.job_id} in Firestore")
        return job
    
    def list_jobs(self, status: Optional[str] = None, limit: int = 100) -> list[Job]:
        """List jobs with optional status filter"""
        query = self.collection
        
        if status:
            query = query.where('status', '==', status)
        
        query = query.order_by('created_at', direction=firestore.Query.DESCENDING).limit(limit)
        
        jobs = []
        for doc in query.stream():
            data = doc.to_dict()
            # Convert timestamps
            for field in ['created_at', 'updated_at', 'completed_at']:
                if field in data and data[field]:
                    if isinstance(data[field], str):
                        data[field] = datetime.fromisoformat(data[field].replace('Z', '+00:00'))
            jobs.append(Job(**data))
        
        return jobs


class CloudSQLDatabase(DatabaseInterface):
    """Cloud SQL (PostgreSQL) implementation"""
    
    def __init__(self):
        import psycopg2
        from psycopg2.extras import RealDictCursor
        
        self.conn = psycopg2.connect(
            host=settings.DB_HOST,
            port=settings.DB_PORT,
            database=settings.DB_NAME,
            user=settings.DB_USER,
            password=settings.DB_PASSWORD
        )
        self.conn.autocommit = True
        logger.info(f"Connected to Cloud SQL database: {settings.DB_NAME}")
        
        # Create table if not exists
        self._create_table()
    
    def _create_table(self):
        """Create jobs table if it doesn't exist"""
        with self.conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS ingestion_jobs (
                    job_id VARCHAR(36) PRIMARY KEY,
                    file_path TEXT NOT NULL,
                    file_generation VARCHAR(255),
                    status VARCHAR(20) NOT NULL,
                    created_at TIMESTAMP NOT NULL,
                    updated_at TIMESTAMP NOT NULL,
                    completed_at TIMESTAMP,
                    error_details TEXT,
                    retry_count INTEGER DEFAULT 0,
                    UNIQUE(file_path, file_generation)
                )
            """)
            
            # Create indexes
            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_status ON ingestion_jobs(status)
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_created_at ON ingestion_jobs(created_at DESC)
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_file_path ON ingestion_jobs(file_path)
            """)
    
    def create_job(self, job: Job) -> Job:
        """Create a new job in Cloud SQL"""
        with self.conn.cursor() as cur:
            cur.execute("""
                INSERT INTO ingestion_jobs 
                (job_id, file_path, file_generation, status, created_at, updated_at, 
                 completed_at, error_details, retry_count)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, (
                job.job_id,
                job.file_path,
                job.file_generation,
                job.status.value,
                job.created_at,
                job.updated_at,
                job.completed_at,
                job.error_details,
                job.retry_count
            ))
        logger.info(f"Created job {job.job_id} in Cloud SQL")
        return job
    
    def get_job(self, job_id: str) -> Optional[Job]:
        """Get job by ID from Cloud SQL"""
        from psycopg2.extras import RealDictCursor
        
        with self.conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("""
                SELECT * FROM ingestion_jobs WHERE job_id = %s
            """, (job_id,))
            
            row = cur.fetchone()
            if row:
                return Job(**dict(row))
        return None
    
    def get_job_by_file(self, file_path: str, generation: Optional[str] = None) -> Optional[Job]:
        """Get job by file path and generation"""
        from psycopg2.extras import RealDictCursor
        
        with self.conn.cursor(cursor_factory=RealDictCursor) as cur:
            if generation:
                cur.execute("""
                    SELECT * FROM ingestion_jobs 
                    WHERE file_path = %s AND file_generation = %s
                    ORDER BY created_at DESC
                    LIMIT 1
                """, (file_path, generation))
            else:
                cur.execute("""
                    SELECT * FROM ingestion_jobs 
                    WHERE file_path = %s
                    ORDER BY created_at DESC
                    LIMIT 1
                """, (file_path,))
            
            row = cur.fetchone()
            if row:
                return Job(**dict(row))
        return None
    
    def update_job(self, job: Job) -> Job:
        """Update an existing job in Cloud SQL"""
        job.updated_at = datetime.utcnow()
        
        with self.conn.cursor() as cur:
            cur.execute("""
                UPDATE ingestion_jobs
                SET file_path = %s,
                    file_generation = %s,
                    status = %s,
                    updated_at = %s,
                    completed_at = %s,
                    error_details = %s,
                    retry_count = %s
                WHERE job_id = %s
            """, (
                job.file_path,
                job.file_generation,
                job.status.value,
                job.updated_at,
                job.completed_at,
                job.error_details,
                job.retry_count,
                job.job_id
            ))
        logger.info(f"Updated job {job.job_id} in Cloud SQL")
        return job
    
    def list_jobs(self, status: Optional[str] = None, limit: int = 100) -> list[Job]:
        """List jobs with optional status filter"""
        from psycopg2.extras import RealDictCursor
        
        with self.conn.cursor(cursor_factory=RealDictCursor) as cur:
            if status:
                cur.execute("""
                    SELECT * FROM ingestion_jobs
                    WHERE status = %s
                    ORDER BY created_at DESC
                    LIMIT %s
                """, (status, limit))
            else:
                cur.execute("""
                    SELECT * FROM ingestion_jobs
                    ORDER BY created_at DESC
                    LIMIT %s
                """, (limit,))
            
            rows = cur.fetchall()
            return [Job(**dict(row)) for row in rows]


# Singleton database instance
_db_instance: Optional[DatabaseInterface] = None


def get_db() -> DatabaseInterface:
    """
    Get database instance based on configuration.
    Returns a singleton - either Firestore or Cloud SQL implementation.
    """
    global _db_instance
    if _db_instance is None:
        if settings.USE_FIRESTORE:
            _db_instance = FirestoreDatabase()
        else:
            _db_instance = CloudSQLDatabase()
    return _db_instance