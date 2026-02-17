Here's the `README.md`:

```markdown
# Ingestion Orchestrator Microservice

Coordinates the document ingestion pipeline for tax rulings at the Israel Tax Authority. This microservice detects new documents uploaded to Google Cloud Storage, orchestrates processing through chunking and indexing services, and manages document lifecycle.

## 🏗️ Architecture

```
┌─────────────────┐
│  Upload Bucket  │
└────────┬────────┘
         │ (Pub/Sub Event)
         ▼
┌─────────────────────────┐
│ Ingestion Orchestrator  │ ◄─── Manual Trigger
└────────┬────────────────┘
         │
         ├─► Chunking Service
         │
         ├─► Indexing Service
         │
         └─► Move to Completed/Failed Bucket
```

## 📋 Features

- **Automatic ingestion** via GCS Pub/Sub notifications
- **Manual ingestion** via REST API
- **Job tracking** with Firestore or Cloud SQL
- **Retry logic** with exponential backoff
- **File lifecycle management** (upload → completed/failed buckets)
- **Health monitoring** and status endpoints
- **Structured logging** (JSON format for cloud environments)
- **Idempotency** to prevent duplicate processing

## 🚀 Quick Start

### Prerequisites

- Python 3.11+
- Google Cloud Project with:
  - Cloud Storage buckets (upload, completed, failed)
  - Firestore or Cloud SQL database
  - Service account with appropriate permissions
- Docker (for containerized deployment)

### Local Development

1. **Clone the repository**
```bash
git clone https://github.com/your-org/ingestion-orchestrator.git
cd ingestion-orchestrator
```

2. **Install dependencies**
```bash
pip install -r requirements.txt
```

3. **Configure environment**
```bash
cp .env.example .env
# Edit .env with your configuration
nano .env
```

4. **Run the service**
```bash
python -m app.main
# or
uvicorn app.main:app --reload --host 0.0.0.0 --port 8080
```

5. **Test the health endpoint**
```bash
curl http://localhost:8080/health
```

### Docker

```bash
# Build image
docker build -t ingestion-orchestrator:latest .

# Run container
docker run -p 8080:8080 --env-file .env ingestion-orchestrator:latest

# Test
curl http://localhost:8080/health
```

## 📡 API Endpoints

### Health Check
```http
GET /health
```
Returns service health status.

### Webhook - GCS Event
```http
POST /webhook/gcs-event
```
Receives GCS Pub/Sub notifications (automatic trigger).

### Manual Ingestion
```http
POST /ingestions
Content-Type: application/json

{
  "gcs_uri": "gs://bucket/path/to/file.pdf"
}
```
Manually trigger ingestion for an existing file.

### Get Job Status
```http
GET /ingestions/{job_id}
```
Get status of a specific ingestion job.

### List Jobs
```http
GET /ingestions?status=COMPLETED&limit=50
```
List jobs with optional filtering.

Query parameters:
- `status` (optional): Filter by status (PENDING, PROCESSING, COMPLETED, FAILED)
- `limit` (optional): Maximum results (default: 100, max: 1000)

### Retry Failed Job
```http
POST /ingestions/{job_id}/retry
```
Retry a failed ingestion job.

### Callback from Chunking Service
```http
POST /ingestions/{job_id}/callback
Content-Type: application/json

{
  "status": "success",
  "chunks": [...],
  "error": null
}
```
Async callback endpoint for chunking service.

## ⚙️ Configuration

Environment variables (see `.env.example` for full list):

### Required
- `UPLOAD_BUCKET` - GCS bucket for uploaded files
- `COMPLETED_BUCKET` - GCS bucket for successfully processed files
- `FAILED_BUCKET` - GCS bucket for failed files
- `CHUNKING_SERVICE_URL` - URL of chunking microservice

### Optional
- `INDEXING_SERVICE_URL` - URL of indexing service (can be null initially)
- `MAX_RETRY_ATTEMPTS` - Maximum retry attempts (default: 3)
- `MAX_FILE_SIZE_MB` - Maximum file size (default: 100)
- `USE_FIRESTORE` - Use Firestore (true) or Cloud SQL (false)
- `LOG_LEVEL` - Logging level (DEBUG, INFO, WARNING, ERROR)

## 🗄️ Database Schema

### Job Model (Firestore/Cloud SQL)

```json
{
  "job_id": "uuid",
  "file_path": "gs://bucket/file.pdf",
  "file_generation": "1234567890",
  "status": "PENDING|PROCESSING|COMPLETED|FAILED",
  "created_at": "2024-02-16T10:30:00Z",
  "updated_at": "2024-02-16T10:31:00Z",
  "completed_at": "2024-02-16T10:35:00Z",
  "error_details": "error message if failed",
  "retry_count": 0
}
```

## 🔄 Workflow

1. **File Upload** → User uploads document to `UPLOAD_BUCKET`
2. **Event Detection** → GCS triggers Pub/Sub notification
3. **Job Creation** → Orchestrator creates job with PENDING status
4. **File Validation** → Check file type, size, existence
5. **Chunking** → Call chunking service with GCS URI
6. **Status Update** → Update job to PROCESSING
7. **Indexing** → Call indexing service with chunks
8. **Completion** → Move file to COMPLETED_BUCKET, update status
9. **Error Handling** → On failure, move to FAILED_BUCKET, store error details

## 🧪 Testing

```bash
# Run all tests
pytest tests/ -v

# Run with coverage
pytest tests/ --cov=app --cov-report=html

# Run specific test file
pytest tests/test_endpoints.py -v

# Run tests in watch mode (requires pytest-watch)
ptw tests/
```

## 🚢 Deployment

### Cloud Run (Recommended)

```bash
# Build and push image
gcloud builds submit --tag gcr.io/PROJECT_ID/ingestion-orchestrator

# Deploy
gcloud run deploy ingestion-orchestrator \
  --image gcr.io/PROJECT_ID/ingestion-orchestrator \
  --region us-central1 \
  --platform managed \
  --no-allow-unauthenticated \
  --service-account ingestion-sa@PROJECT_ID.iam.gserviceaccount.com \
  --memory 512Mi \
  --cpu 1 \
  --timeout 300 \
  --set-env-vars UPLOAD_BUCKET=tax-rulings-upload,COMPLETED_BUCKET=tax-rulings-completed
```

### CI/CD with Cloud Build

Push to `main` branch triggers automatic deployment:

```bash
# Setup trigger
gcloud builds triggers create github \
  --name="ingestion-orchestrator-main" \
  --repo-name="YOUR_REPO" \
  --repo-owner="YOUR_ORG" \
  --branch-pattern="^main$" \
  --build-config="cloudbuild.yaml"
```

### GKE (Kubernetes)

```bash
# Apply deployment
kubectl apply -f k8s/deployment.yaml

# Expose service
kubectl apply -f k8s/service.yaml
```

## 🔒 Security

### Service Account Permissions

The service account needs these IAM roles:

```bash
# Storage permissions
gcloud projects add-iam-policy-binding PROJECT_ID \
  --member="serviceAccount:ingestion-sa@PROJECT_ID.iam.gserviceaccount.com" \
  --role="roles/storage.objectAdmin"

# Firestore permissions
gcloud projects add-iam-policy-binding PROJECT_ID \
  --member="serviceAccount:ingestion-sa@PROJECT_ID.iam.gserviceaccount.com" \
  --role="roles/datastore.user"

# Cloud Run Invoker (for calling other services)
gcloud run services add-iam-policy-binding chunking-service \
  --region=us-central1 \
  --member="serviceAccount:ingestion-sa@PROJECT_ID.iam.gserviceaccount.com" \
  --role="roles/run.invoker"
```

### Authentication

- All endpoints except `/webhook/gcs-event` require authentication
- Pub/Sub webhook validates JWT tokens from GCP
- Service-to-service calls use IAM-based authentication

## 📊 Monitoring

### Logs

```bash
# View logs in Cloud Logging
gcloud logging read "resource.type=cloud_run_revision AND resource.labels.service_name=ingestion-orchestrator" \
  --limit 50 \
  --format json

# Follow logs in real-time
gcloud run services logs tail ingestion-orchestrator --region us-central1
```

### Metrics

Key metrics to monitor:
- Job success rate
- Processing latency (p50, p95, p99)
- Error rate by status code
- Queue depth (PENDING jobs)
- Retry rate

### Alerts

Set up alerts for:
- High error rate (>5%)
- Stuck jobs (PROCESSING > 1 hour)
- Service downtime
- High retry rate

## 🐛 Troubleshooting

### Common Issues

**Jobs stuck in PROCESSING:**
```bash
# Get stuck jobs
curl -H "Authorization: Bearer $(gcloud auth print-identity-token)" \
  https://SERVICE_URL/ingestions?status=PROCESSING
```

**File validation fails:**
- Check file exists in bucket
- Verify file type is supported (.pdf, .docx, .doc)
- Check file size < MAX_FILE_SIZE_MB

**Chunking service unreachable:**
- Verify CHUNKING_SERVICE_URL is correct
- Check service account has `run.invoker` role
- Test chunking service health endpoint

**Database connection errors:**
- Firestore: Verify project ID and collection name
- Cloud SQL: Check connection string and credentials

## 📚 Project Structure

```
ingestion-orchestrator/
├── app/
│   ├── __init__.py
│   ├── main.py                 # FastAPI app
│   ├── config.py               # Configuration
│   ├── models.py               # Pydantic models
│   ├── database.py             # Database interface
│   ├── services/
│   │   ├── gcs_service.py      # GCS operations
│   │   ├── chunking_client.py  # Chunking service client
│   │   ├── indexing_client.py  # Indexing service client
│   │   └── job_service.py      # Job management
│   └── utils/
│       ├── logging.py          # Structured logging
│       └── retry.py            # Retry logic
├── tests/
├── Dockerfile
├── requirements.txt
├── .env.example
├── cloudbuild.yaml
└── README.md
```

## 🤝 Contributing

1. Create a feature branch: `git checkout -b feature/my-feature`
2. Make changes and add tests
3. Run tests: `pytest tests/`
4. Format code: `black app/ tests/`
5. Commit: `git commit -m "Add my feature"`
6. Push: `git push origin feature/my-feature`
7. Create Pull Request

## 📄 License

Internal use only - Israel Tax Authority

## 📞 Support

- **Team:** IT Department - Tax Authority
- **Contact:** it-support@taxes.gov.il
- **Documentation:** [Confluence Wiki](https://wiki.taxes.gov.il/ingestion-orchestrator)

## 🗺️ Roadmap

- [ ] Add support for batch processing
- [ ] Implement dead letter queue for permanent failures
- [ ] Add metrics dashboard with Grafana
- [ ] Support for additional file formats (xlsx, txt)
- [ ] Integration with document classification service
- [ ] Multi-region deployment
```

**Key features of this README:**
- ✅ **Comprehensive overview** - Architecture, features, workflow
- ✅ **Quick start guides** - Local dev, Docker, deployment
- ✅ **API documentation** - All endpoints with examples
- ✅ **Configuration guide** - Environment variables explained
- ✅ **Deployment instructions** - Cloud Run, GKE, CI/CD
- ✅ **Security setup** - IAM roles and permissions
- ✅ **Monitoring & troubleshooting** - Logs, metrics, common issues
- ✅ **Project structure** - Clear file organization
- ✅ **Contributing guidelines** - How to contribute

This README provides everything needed for developers to understand, run, and maintain the service!