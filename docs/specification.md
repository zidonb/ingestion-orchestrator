# RAG System for Tax Rulings - Project Documentation

## Project Background (RAG System for Tax Rulings)

The following is a description of a Retrieval-Augmented Generation (RAG) system = aimed for Israel Tax Authority - that enables a tax auditor/inspector to view and query tax rulings ("החלטות מיסוי") that are relevant to a specific case file. The solution will be deployed on Google Cloud and implemented using a microservices architecture. The overall picture is still evolving, but the current design includes the following ingestion flow:

### 1. Ingestion / Orchestration Microservice (FastAPI)

We plan to maintain a dedicated Google Cloud Storage bucket where tax ruling documents are uploaded. An orchestration microservice (implemented in FastAPI) will be responsible for:
* Detecting new files arriving in the upload bucket (e.g., via an event trigger / notification mechanism).
* Initiating downstream processing by sending the newly uploaded document to a second microservice that performs document chunking.
* After successful processing, moving the original document from the upload bucket to a separate "completed" bucket to indicate that ingestion has finished.

### 2. Chunking Microservice

A second microservice will receive the uploaded document and:
* Parse the document and split it into semantically meaningful chunks suitable for retrieval.
* Return (or persist) the generated chunks, along with relevant metadata (document identifiers, chunk order, offsets, etc.).

### 3. Indexing into the RAG Retrieval Layer

The extracted chunks (and potentially the full document as well) will then be indexed into the retrieval layer that supports the RAG system (e.g., Elasticsearch / related platform). One open design decision is where the indexing responsibility should reside:
* Either the orchestration service performs the indexing after the chunking completes, or
* The chunking service indexes the chunks directly as part of its processing pipeline. At this stage, we are refining service boundaries, responsibilities, and the end-to-end workflow, but the goal is a reliable ingestion pipeline that converts uploaded tax rulings into retrievable chunks, stores lifecycle state via bucket transitions (uploaded → completed), and makes the content searchable for downstream RAG question answering.

---

# Ingestion/Orchestration Microservice Specification

## Purpose
Coordinate the document ingestion pipeline - detect new files, orchestrate processing workflow, manage document lifecycle and track job status.

## Responsibilities
1. Detect new files via GCS event trigger (Pub/Sub notification)
2. Create ingestion job record (job_id, file_path, timestamp, status)
3. Trigger chunking service with GCS URI and job_id
4. Track job status through workflow (PENDING → PROCESSING → COMPLETED/FAILED)
5. Move files based on outcome:
   * Success → completed bucket
   * Failure → failed bucket (or mark failed)
6. Trigger indexing (call indexing service or pass to next component)
7. Handle errors with retry logic and store error details
8. Log all operations for audit trail

## API Endpoints
* `POST /webhook/gcs-event` - Receive GCS event notifications, automatic trigger for the pipeline
* `POST /ingestions` - Manual trigger with GCS URI (optional) for re-ingest documents that are already in GCS
* `GET /ingestions` - List all jobs (with filters: status, date range) for monitoring and debugging
* `GET /ingestions/{job_id}` - Get job status for Frontend/UI
* `POST /ingestions/{job_id}/callback` - Async callback from chunking service
* `POST /ingestions/{job_id}/retry` - Retry failed jobs
* `GET /health` - Health check

## Job State Management
Store in Firestore/Cloud SQL:
* Job ID (UUID)
* File path (GCS URI)
* File generation/version (for idempotency)
* Status: `PENDING → PROCESSING → COMPLETED | FAILED`
* Timestamps (created, updated, completed)
* Error details (if failed)
* Retry count

## Workflow
1. File arrives → GCS triggers Pub/Sub event
2. Create job → Generate job_id, persist as PENDING
3. Validate file → Check file type, size, format
4. Call chunking service → Pass GCS URI + job_id
   * If SYNC: Wait for response, then proceed to step 5
   * If ASYNC: Return immediately, service updates via /callback endpoint later
5. On success:
   * Update status to COMPLETED
   * Move file to completed bucket
   * Trigger indexing step
6. On failure:
   * Update status to FAILED
   * Move file to failed bucket
   * Store error details

## Configuration
* Upload bucket name
* Completed bucket name
* Failed bucket name
* Chunking service URL
* Indexing service URL (if applicable)
* Retry attempts (default: 3)
* Retry backoff strategy
* Supported file types (PDF, DOCX, etc.)
* Max file size

## Non-Functional Requirements
* **Idempotency**: Same file event processed only once
  * Check if job already exists for same file (by GCS URI + file generation/version)
  * If job exists and is COMPLETED → skip, return existing job_id
  * If job exists and is PROCESSING → return existing job_id (already in progress)
  * If job exists and is FAILED → allow retry or return failed status
* **Retries**: Exponential backoff for transient failures
* **Dead-letter**: Move to DLQ after max retries exceeded
* **Authentication**: Service-to-service via IAM/OIDC (no unauthenticated access except Pub/Sub webhook with token verification)
* **Observability**: Structured logging, metrics (success/failure rates), tracing

## Tech Stack
* FastAPI
* Google Cloud Storage client
* Pub/Sub (event notifications)
* Firestore or Cloud SQL (job state)
* Cloud Run or GKE (deployment)
* Python httpx or requests (for calling chunking/indexing services)

## File Structure

```
ingestion-orchestrator/
├── app/
│   ├── __init__.py
│   ├── main.py                    # FastAPI app, endpoints, startup/shutdown
│   ├── config.py                  # Configuration (bucket names, URLs, env vars)
│   ├── models.py                  # Pydantic models (Job, GCSEvent, etc.)
│   ├── database.py                # Firestore/Cloud SQL connection
│   ├── services/
│   │   ├── __init__.py
│   │   ├── gcs_service.py         # GCS operations (move files, validate)
│   │   ├── chunking_client.py     # Call chunking microservice
│   │   ├── indexing_client.py     # Call indexing service (if needed)
│   │   └── job_service.py         # Job CRUD operations, state management
│   └── utils/
│       ├── __init__.py
│       ├── logging.py             # Structured logging setup
│       └── retry.py               # Retry logic with backoff
├── tests/
│   ├── __init__.py
│   ├── test_endpoints.py
│   ├── test_job_service.py
│   └── test_gcs_service.py
├── Dockerfile                      # Container image definition
├── requirements.txt                # Python dependencies
├── .env.example                    # Example environment variables
├── cloudbuild.yaml                 # CI/CD build config (optional)
└── README.md                       # Documentation
```

## Key Files Explained

**`main.py`** - FastAPI app with all endpoints

**`config.py`** - Load from environment variables:
```python
UPLOAD_BUCKET = "tax-rulings-upload"
COMPLETED_BUCKET = "tax-rulings-completed"
FAILED_BUCKET = "tax-rulings-failed"
CHUNKING_SERVICE_URL = "https://chunking-service.run.app"
```

**`models.py`** - Data structures:
```python
class Job(BaseModel):
    job_id: str
    file_path: str
    status: str  # PENDING, PROCESSING, COMPLETED, FAILED
    created_at: datetime
```

**`gcs_service.py`** - Move files between buckets, validate files

**`job_service.py`** - Create jobs, update status, query jobs

## Packaging & Deployment

### 1. Container Image (Docker)
Build once, run anywhere:

```dockerfile
FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt
COPY app/ ./app/
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8080"]
```

### 2. Deployment Options

**Option A: Cloud Run (Recommended)**
* Serverless, auto-scales, fully managed
* Pay only when processing requests
* Simple deployment:

```bash
gcloud run deploy ingestion-orchestrator \
  --source . \
  --region us-central1 \
  --no-allow-unauthenticated \
  --service-account ingestion-sa@project.iam.gserviceaccount.com
```

**Note**: Only the `/webhook/gcs-event` endpoint should accept Pub/Sub (with token verification). All other endpoints require authentication.

**Option B: GKE (Kubernetes)**
* More control, better for complex microservices
* Requires `deployment.yaml` manifest
* Good if you have many microservices

**Option C: Compute Engine VM**
* Full control but more maintenance
* Run Docker container on VM

### 3. Configuration Management
Environment variables via:
* Cloud Run: Set in console or via `--set-env-vars`
* GKE: ConfigMaps and Secrets
* VM: `.env` file

### 4. CI/CD Pipeline
**cloudbuild.yaml** for automatic deployment:

```yaml
steps:
  - name: 'gcr.io/cloud-builders/docker'
    args: ['build', '-t', 'gcr.io/$PROJECT_ID/ingestion-orchestrator', '.']
  - name: 'gcr.io/cloud-builders/docker'
    args: ['push', 'gcr.io/$PROJECT_ID/ingestion-orchestrator']
  - name: 'gcr.io/cloud-builders/gcloud'
    args: ['run', 'deploy', 'ingestion-orchestrator', 
           '--image', 'gcr.io/$PROJECT_ID/ingestion-orchestrator',
           '--region', 'us-central1',
           '--no-allow-unauthenticated',
           '--service-account', 'ingestion-sa@$PROJECT_ID.iam.gserviceaccount.com']
```

**Trigger**: Push to main branch → Auto build & deploy

## Summary
* **Files**: ~10-15 Python files in structured folders
* **Package**: Docker container
* **Deploy**: Cloud Run (easiest) or GKE
* **CI/CD**: Cloud Build auto-deploys on git push