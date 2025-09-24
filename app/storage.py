import json
import redis.asyncio as redis
from typing import Optional, List
from datetime import datetime, timedelta
from .models import BatchRecord, HospitalRecord, HospitalStatus
from .config import settings


class BatchStorage:
    def __init__(self):
        self.redis: Optional[redis.Redis] = None
    
    async def connect(self):
        """Initialize Redis connection"""
        self.redis = await redis.from_url(
            settings.redis_url,
            decode_responses=True
        )
    
    async def disconnect(self):
        """Close Redis connection"""
        if self.redis:
            await self.redis.close()
    
    async def save_batch(self, batch: BatchRecord):
        """Save batch record to Redis"""
        key = f"batch:{batch.batch_id}"
        data = batch.model_dump_json()
        await self.redis.setex(
            key, 
            timedelta(days=settings.batch_retention_days),
            data
        )
        
        # Also store hash for idempotency check
        await self.redis.setex(
            f"csv_hash:{batch.csv_hash}",
            timedelta(days=settings.batch_retention_days),
            batch.batch_id
        )
    
    async def get_batch(self, batch_id: str) -> Optional[BatchRecord]:
        """Retrieve batch record from Redis"""
        key = f"batch:{batch_id}"
        data = await self.redis.get(key)
        if data:
            return BatchRecord.model_validate_json(data)
        return None
    
    async def update_batch(self, batch: BatchRecord):
        """Update existing batch record"""
        await self.save_batch(batch)
    
    async def find_batch_by_hash(self, csv_hash: str) -> Optional[str]:
        """Find batch ID by CSV hash for idempotency"""
        batch_id = await self.redis.get(f"csv_hash:{csv_hash}")
        return batch_id
    
    # Update the update_hospital_status method in storage.py


    async def update_hospital_status(
        self, 
        batch_id: str, 
        row: int, 
        status: str,
        hospital_id: Optional[int] = None,
        error_message: Optional[str] = None
    ):
        """Update individual hospital status within a batch"""
        batch = await self.get_batch(batch_id)
        if batch:
            for hospital in batch.hospitals:
                if hospital.row == row:
                    hospital.status = status
                    if hospital_id:
                        hospital.hospital_id = hospital_id
                    if error_message:
                        hospital.error_message = error_message
                    hospital.retry_count += 1
                    break
            
            # Update counters correctly
            batch.processed_hospitals = sum(
                1 for h in batch.hospitals 
                if h.status not in [HospitalStatus.PENDING, HospitalStatus.CREATING]
            )
            batch.failed_hospitals = sum(
                1 for h in batch.hospitals 
                if h.status == HospitalStatus.FAILED
            )
            
            await self.update_batch(batch)
        
    async def get_failed_hospitals(self, batch_id: str) -> List[HospitalRecord]:
        """Get all failed hospitals in a batch for retry"""
        batch = await self.get_batch(batch_id)
        if batch:
            return [h for h in batch.hospitals if h.status == "failed"]
        return []


# Global storage instance
storage = BatchStorage()