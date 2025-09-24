# Hospital Bulk Processing System

A scalable bulk processing system for hospital records that integrates with an existing Hospital Directory API.

## Features

- CSV upload and validation using Pandas
- Concurrent processing with configurable batch sizes
- Idempotent uploads (same CSV won't be processed twice)
- Resume capability for failed records
- Real-time progress updates via WebSocket
- Comprehensive error handling and retry logic
- Simple web interface for upload and monitoring

## Requirements

- Python 3.8+
- Redis (for storage)
- Docker & Docker Compose (optional)

## Installation & Running

### Method 1: Using Docker Compose (Recommended)

```bash
# Clone the repository
git clone git@github.com:ValacShadow/BulkService.git
cd hospital-bulk-processor

# Start all services
docker-compose up -d

# View logs
docker-compose logs -f app

# Access the application
# API: http://localhost:8000/docs
# Web UI: http://localhost:8000/static/index.html