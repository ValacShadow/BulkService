import asyncio  # Missing import
import hashlib
from typing import Optional
import httpx
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from contextlib import asynccontextmanager
from fastapi import FastAPI, UploadFile, File, WebSocket, HTTPException, BackgroundTasks

from .models import *
from .csv_validator import CSVValidator
from .storage import storage
from .batch_processor import processor
from .websocket_manager import manager
from .config import settings


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup
    await storage.connect()
    yield
    # Shutdown
    await storage.disconnect()

app = FastAPI(
    title="Hospital Bulk Processing API",
    description="Bulk processing system for hospital records",
    version="1.0.0",
    lifespan=lifespan
)

# Configure CORS for frontend
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Mount static files for frontend
app.mount("/static", StaticFiles(directory="frontend"), name="static")


@app.post("/hospitals/bulk", response_model=BulkUploadResponse)
async def bulk_upload_hospitals(
    background_tasks: BackgroundTasks,
    file: UploadFile = File(...)
):
    """Upload CSV file and process hospitals in bulk"""
    # Read file content
    content = await file.read()
    
    # Check for idempotency
    csv_hash = hashlib.sha256(content).hexdigest()
    existing_batch_id = await storage.find_batch_by_hash(csv_hash)
    
    if existing_batch_id:
        existing_batch = await storage.get_batch(existing_batch_id)
        return BulkUploadResponse(
            batch_id=existing_batch_id,
            status="already_exists",
            total_hospitals=existing_batch.total_hospitals,
            message="This CSV file has already been processed"
        )
    
    # Validate CSV
    validation = CSVValidator.validate_csv(content, settings.max_csv_rows)
    if not validation.valid:
        raise HTTPException(status_code=400, detail=validation.model_dump())  # Changed from dict()
    
    # Parse CSV and create batch
    records, csv_hash = CSVValidator.parse_csv(content)
    
    # Create batch record
    batch = BatchRecord(
        total_hospitals=len(records),
        csv_hash=csv_hash,
        hospitals=[
            HospitalRecord(
                row=r['row'],
                name=r['name'],
                address=r['address'],
                phone=r.get('phone')
            ) for r in records
        ]
    )
    
    # Save batch
    await storage.save_batch(batch)
    
    # Start processing in background
    background_tasks.add_task(processor.process_batch, batch.batch_id)
    
    return BulkUploadResponse(
        batch_id=batch.batch_id,
        status="processing",
        total_hospitals=batch.total_hospitals,
        message="CSV uploaded successfully. Processing started."
    )


@app.post("/hospitals/validate", response_model=ValidationResponse)
async def validate_csv(file: UploadFile = File(...)):
    """Validate CSV file without processing"""
    content = await file.read()
    return CSVValidator.validate_csv(content, settings.max_csv_rows)


@app.get("/batches/{batch_id}")
async def get_batch_status(batch_id: str):
    """Get current status of a batch"""
    batch = await storage.get_batch(batch_id)
    if not batch:
        raise HTTPException(status_code=404, detail="Batch not found")
    
    return {
        "batch_id": batch.batch_id,
        "status": batch.status,
        "total_hospitals": batch.total_hospitals,
        "processed_hospitals": batch.processed_hospitals,
        "failed_hospitals": batch.failed_hospitals,
        "batch_activated": batch.batch_activated,
        "processing_time_seconds": batch.processing_time_seconds,
        "hospitals": [
            {
                "row": h.row,
                "hospital_id": h.hospital_id,
                "name": h.name,
                "status": h.status,
                "error_message": h.error_message
            } for h in batch.hospitals
        ]
    }


@app.post("/batches/{batch_id}/retry")
async def retry_failed_hospitals(
    batch_id: str,
    background_tasks: BackgroundTasks,
    retry_request: Optional[RetryRequest] = None
):
    """Retry failed hospitals in a batch"""
    batch = await storage.get_batch(batch_id)
    if not batch:
        raise HTTPException(status_code=404, detail="Batch not found")
    
    # Reset status for failed/pending hospitals
    hospital_rows = retry_request.hospital_rows if retry_request else None
    updated_count = 0
    
    for hospital in batch.hospitals:
        should_retry = False
        
        if hospital_rows:
            # Retry specific rows
            should_retry = (hospital.row in hospital_rows and 
                          hospital.status in [HospitalStatus.FAILED, HospitalStatus.PENDING])
        else:
            # Retry all failed/pending
            should_retry = hospital.status in [HospitalStatus.FAILED, HospitalStatus.PENDING]
        
        if should_retry:
            hospital.status = HospitalStatus.PENDING
            hospital.error_message = None
            updated_count += 1
    
    await storage.update_batch(batch)
    
    if updated_count == 0:
        return {
            "batch_id": batch_id,
            "status": "no_hospitals_to_retry",
            "message": "No failed or pending hospitals found to retry"
        }
    
    # Start resume processing
    background_tasks.add_task(processor.process_batch, batch_id, True)
    
    return {
        "batch_id": batch_id,
        "status": "retry_started",
        "message": f"Retry processing started for {updated_count} hospitals"
    }


@app.websocket("/ws/batches/{batch_id}")
async def websocket_endpoint(websocket: WebSocket, batch_id: str):
    """WebSocket endpoint for real-time progress updates"""
    await manager.connect(websocket, batch_id)
    try:
        # Send initial status
        batch = await storage.get_batch(batch_id)
        if batch:
            await websocket.send_json({
                "type": "initial",
                "batch_id": batch_id,
                "status": batch.status,
                "processed": batch.processed_hospitals,
                "total": batch.total_hospitals
            })
        
        # Keep connection alive until processing is done
        while True:
            try:
                # Wait for client messages (ping/pong)
                data = await asyncio.wait_for(websocket.receive_text(), timeout=60.0)
                
                # Check if batch is still processing
                batch = await storage.get_batch(batch_id)
                if batch and batch.status not in [BatchStatus.PENDING, BatchStatus.PROCESSING]:
                    # Send final status and close
                    await websocket.send_json({
                        "type": "final",
                        "batch_id": batch_id,
                        "status": batch.status,
                        "processed": batch.processed_hospitals,
                        "total": batch.total_hospitals,
                        "final": True
                    })
                    break
                    
            except asyncio.TimeoutError:
                # Send ping to keep connection alive
                try:
                    await websocket.send_json({"type": "ping"})
                except:
                    break
            except:
                break
                
    except Exception as e:
        print(f"WebSocket error: {e}")
    finally:
        manager.disconnect(websocket, batch_id)


@app.post("/batches/{batch_id}/activate")
async def activate_batch_manually(batch_id: str):
    """Manually activate all hospitals in a batch"""
    batch = await storage.get_batch(batch_id)
    if not batch:
        raise HTTPException(status_code=404, detail="Batch not found")
    
    # Check if there are any hospitals to activate
    hospitals_to_activate = sum(
        1 for h in batch.hospitals 
        if h.status == HospitalStatus.CREATED_NOT_ACTIVATED
    )
    
    if hospitals_to_activate == 0:
        return {
            "success": False,
            "message": "No hospitals to activate in this batch"
        }
    
    async with httpx.AsyncClient(timeout=settings.api_timeout) as client:
        success = await processor.activate_batch(client, batch_id)
    
    if success:
        return {
            "success": True,
            "message": f"Successfully activated {hospitals_to_activate} hospitals"
        }
    else:
        raise HTTPException(status_code=500, detail="Failed to activate batch")


@app.get("/health")
async def health_check():
    """Health check endpoint"""
    return {"status": "healthy"}