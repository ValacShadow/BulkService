from enum import Enum
from datetime import datetime
from typing import Optional, List
from pydantic import BaseModel, Field
import uuid


class BatchStatus(str, Enum):
    PENDING = "pending"
    PROCESSING = "processing"
    PARTIALLY_COMPLETED = "partially_completed"
    COMPLETED = "completed"
    FAILED = "failed"


class HospitalStatus(str, Enum):
    PENDING = "pending"
    CREATING = "creating"
    CREATED_NOT_ACTIVATED = "created_not_activated"
    CREATED_AND_ACTIVATED = "created_and_activated"
    FAILED = "failed"


class HospitalRecord(BaseModel):
    row: int
    hospital_id: Optional[int] = None
    name: str
    address: str
    phone: Optional[str] = None
    status: HospitalStatus = HospitalStatus.PENDING
    error_message: Optional[str] = None
    retry_count: int = 0


class BatchRecord(BaseModel):
    batch_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    status: BatchStatus = BatchStatus.PENDING
    total_hospitals: int
    processed_hospitals: int = 0
    failed_hospitals: int = 0
    batch_activated: bool = False
    processing_started_at: Optional[datetime] = None
    processing_completed_at: Optional[datetime] = None
    processing_time_seconds: Optional[float] = None
    csv_hash: str
    hospitals: List[HospitalRecord] = []


class BulkUploadResponse(BaseModel):
    batch_id: str
    status: str
    total_hospitals: int
    message: str


class ValidationError(BaseModel):
    row: Optional[int] = None
    field: Optional[str] = None
    error: str


class ValidationResponse(BaseModel):
    valid: bool
    errors: List[ValidationError]
    total_rows: int


class ProgressUpdate(BaseModel):
    type: str = "progress"
    batch_id: str
    processed: int
    total: int
    current_hospital: Optional[str] = None
    status: str


class RetryRequest(BaseModel):
    hospital_rows: Optional[List[int]] = None