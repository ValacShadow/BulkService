import asyncio
import httpx
from datetime import datetime
from typing import List, Optional
from .models import BatchRecord, HospitalRecord, BatchStatus, HospitalStatus
from .storage import storage
from .config import settings
from .websocket_manager import manager


class BatchProcessor:
    async def process_batch(self, batch_id: str, resume: bool = False):
        """Process all hospitals with proper progress tracking"""
        print(f"Starting batch processing for {batch_id}, resume={resume}")
        start_time = datetime.now()
        
        try:
            # Get batch record
            batch = await storage.get_batch(batch_id)
            if not batch:
                print(f"Batch {batch_id} not found")
                return
            
            # Update status to processing
            batch.status = BatchStatus.PROCESSING
            batch.processing_started_at = start_time
            await storage.update_batch(batch)
            await self.send_progress_update(batch_id)
            
            # Get hospitals to process
            if resume:
                hospitals_to_process = [
                    h for h in batch.hospitals 
                    if h.status in [HospitalStatus.FAILED, HospitalStatus.PENDING]
                ]
            else:
                hospitals_to_process = batch.hospitals
            
            print(f"Processing {len(hospitals_to_process)} hospitals")
            
            if not hospitals_to_process:
                # If resuming and no hospitals to process, check if we need to activate
                batch = await storage.get_batch(batch_id)
                await self.try_activate_if_needed(batch_id)
                
                # Update final status
                batch = await storage.get_batch(batch_id)
                batch.status = BatchStatus.COMPLETED
                await storage.update_batch(batch)
                await self.send_progress_update(batch_id, final=True)
                return
            
            # Process all hospitals
            async with httpx.AsyncClient(timeout=30.0) as client:
                # Process in smaller chunks to show progress
                chunk_size = 5
                for i in range(0, len(hospitals_to_process), chunk_size):
                    chunk = hospitals_to_process[i:i + chunk_size]
                    print(f"Processing chunk {i//chunk_size + 1}: {len(chunk)} hospitals")
                    
                    # Create tasks for chunk
                    tasks = []
                    for hospital in chunk:
                        task = self.process_hospital(client, hospital, batch_id)
                        tasks.append(task)
                    
                    # Wait for chunk to complete
                    results = await asyncio.gather(*tasks, return_exceptions=True)
                    
                    # Log any errors
                    for j, result in enumerate(results):
                        if isinstance(result, Exception):
                            print(f"Error in chunk: {result}")
                    
                    # Send progress update after each chunk
                    await self.send_progress_update(batch_id)
                    
                    # Small delay between chunks
                    if i + chunk_size < len(hospitals_to_process):
                        await asyncio.sleep(0.5)
                
                # After all processing attempts are done, get fresh batch state
                batch = await storage.get_batch(batch_id)
                
                # Count statuses
                pending_count = sum(1 for h in batch.hospitals if h.status == HospitalStatus.PENDING)
                failed_count = sum(1 for h in batch.hospitals if h.status == HospitalStatus.FAILED)
                created_not_activated = sum(1 for h in batch.hospitals if h.status == HospitalStatus.CREATED_NOT_ACTIVATED)
                already_activated = sum(1 for h in batch.hospitals if h.status == HospitalStatus.CREATED_AND_ACTIVATED)
                
                print(f"Status after processing - Pending: {pending_count}, Failed: {failed_count}, "
                      f"Created not activated: {created_not_activated}, Already activated: {already_activated}")
                
                # Only try to activate if:
                # 1. There are hospitals that need activation
                # 2. No hospitals are pending or failed
                # 3. Batch hasn't been activated yet
                if created_not_activated > 0 and pending_count == 0 and failed_count == 0 and not batch.batch_activated:
                    print(f"All hospitals processed successfully. Activating batch {batch_id}")
                    activated = await self.activate_batch(client, batch_id)
                    if activated:
                        print(f"Batch {batch_id} activated successfully")
                    else:
                        print(f"Failed to activate batch {batch_id}")
                elif batch.batch_activated:
                    print(f"Batch {batch_id} is already activated")
                elif pending_count > 0 or failed_count > 0:
                    print(f"Cannot activate batch: {pending_count} pending, {failed_count} failed hospitals")
            
            # Update final batch status
            batch = await storage.get_batch(batch_id)
            end_time = datetime.now()
            batch.processing_completed_at = end_time
            batch.processing_time_seconds = (end_time - start_time).total_seconds()
            
            # Recount final results
            pending_count = sum(1 for h in batch.hospitals if h.status == HospitalStatus.PENDING)
            failed_count = sum(1 for h in batch.hospitals if h.status == HospitalStatus.FAILED)
            successful_count = sum(1 for h in batch.hospitals if h.status in [
                HospitalStatus.CREATED_NOT_ACTIVATED, 
                HospitalStatus.CREATED_AND_ACTIVATED
            ])
            
            print(f"Final counts - Successful: {successful_count}, Failed: {failed_count}, Pending: {pending_count}")
            
            # Set final status
            if failed_count == 0 and pending_count == 0 and batch.batch_activated:
                batch.status = BatchStatus.COMPLETED
            elif successful_count > 0:
                batch.status = BatchStatus.PARTIALLY_COMPLETED
            else:
                batch.status = BatchStatus.FAILED
            
            await storage.update_batch(batch)
            
            # Send final update
            await self.send_progress_update(batch_id, final=True)
            
        except Exception as e:
            print(f"Batch processing error: {e}")
            import traceback
            traceback.print_exc()
            
            # Update batch status to failed
            batch = await storage.get_batch(batch_id)
            if batch:
                batch.status = BatchStatus.FAILED
                await storage.update_batch(batch)
                await self.send_progress_update(batch_id, final=True)
    
    async def process_hospital(
        self, 
        client: httpx.AsyncClient,
        hospital: HospitalRecord,
        batch_id: str
    ):
        """Process individual hospital with error handling"""
        try:
            print(f"Processing hospital row {hospital.row}: {hospital.name}")
            
            # Skip if already processed
            if hospital.status in [HospitalStatus.CREATED_NOT_ACTIVATED, HospitalStatus.CREATED_AND_ACTIVATED]:
                print(f"Hospital row {hospital.row} already processed, skipping")
                return
            
            # Update status to creating
            await storage.update_hospital_status(
                batch_id, hospital.row, HospitalStatus.CREATING
            )
            
            # Prepare payload
            payload = {
                "name": hospital.name,
                "address": hospital.address,
                "creation_batch_id": batch_id
            }
            if hospital.phone:
                payload["phone"] = hospital.phone
            
            # Make API call
            response = await client.post(
                f"{settings.hospital_api_base}/hospitals/",
                json=payload
            )
            
            if response.status_code in (200, 201):
                hospital_data = response.json()
                await storage.update_hospital_status(
                    batch_id,
                    hospital.row,
                    HospitalStatus.CREATED_NOT_ACTIVATED,
                    hospital_id=hospital_data.get("id")
                )
                print(f"✓ Hospital row {hospital.row} created with ID {hospital_data.get('id')}")
            else:
                error_msg = f"API returned {response.status_code}: {response.text[:200]}"
                print(f"✗ Hospital row {hospital.row} failed: {error_msg}")
                await storage.update_hospital_status(
                    batch_id,
                    hospital.row,
                    HospitalStatus.FAILED,
                    error_message=error_msg
                )
        
        except Exception as e:
            error_msg = str(e)
            print(f"✗ Hospital row {hospital.row} exception: {error_msg}")
            await storage.update_hospital_status(
                batch_id,
                hospital.row,
                HospitalStatus.FAILED,
                error_message=error_msg
            )
    
    async def activate_batch(self, client: httpx.AsyncClient, batch_id: str) -> bool:
        """Activate all hospitals in a batch"""
        try:
            # Get fresh batch state
            batch = await storage.get_batch(batch_id)
            
            # Double check that all hospitals are created and none are already activated
            created_not_activated = sum(1 for h in batch.hospitals if h.status == HospitalStatus.CREATED_NOT_ACTIVATED)
            already_activated = sum(1 for h in batch.hospitals if h.status == HospitalStatus.CREATED_AND_ACTIVATED)
            
            if already_activated > 0:
                print(f"✗ Cannot activate: {already_activated} hospitals are already activated")
                return False
            
            if created_not_activated == 0:
                print(f"✗ No hospitals to activate")
                return False
            
            response = await client.patch(
                f"{settings.hospital_api_base}/hospitals/batch/{batch_id}/activate"
            )
            
            if response.status_code == 200:
                # Update all created hospitals to activated
                batch = await storage.get_batch(batch_id)
                activated_count = 0
                for hospital in batch.hospitals:
                    if hospital.status == HospitalStatus.CREATED_NOT_ACTIVATED:
                        hospital.status = HospitalStatus.CREATED_AND_ACTIVATED
                        activated_count += 1
                
                batch.batch_activated = True
                await storage.update_batch(batch)
                print(f"✓ Activated {activated_count} hospitals in batch {batch_id}")
                return True
            else:
                print(f"✗ Activation failed: {response.status_code} - {response.text}")
                return False
        except Exception as e:
            print(f"✗ Activation exception: {e}")
            return False
    
    async def try_activate_if_needed(self, batch_id: str) -> bool:
        """Helper method to check and activate batch if all conditions are met"""
        try:
            async with httpx.AsyncClient(timeout=settings.api_timeout) as client:
                batch = await storage.get_batch(batch_id)
                
                # Count statuses
                created_not_activated = sum(1 for h in batch.hospitals if h.status == HospitalStatus.CREATED_NOT_ACTIVATED)
                pending_failed = sum(1 for h in batch.hospitals if h.status in [HospitalStatus.PENDING, HospitalStatus.FAILED])
                
                if created_not_activated > 0 and pending_failed == 0 and not batch.batch_activated:
                    print(f"Attempting to activate batch {batch_id} with {created_not_activated} hospitals")
                    return await self.activate_batch(client, batch_id)
                
                return False
        except Exception as e:
            print(f"Error in try_activate_if_needed: {e}")
            return False
    
    async def send_progress_update(self, batch_id: str, final: bool = False):
        """Send WebSocket progress update"""
        try:
            batch = await storage.get_batch(batch_id)
            if batch:
                update = {
                    "type": "progress",
                    "batch_id": batch_id,
                    "processed": batch.processed_hospitals,
                    "total": batch.total_hospitals,
                    "status": batch.status,
                    "final": final
                }
                await manager.broadcast(batch_id, update)
                print(f"Sent progress update: {batch.processed_hospitals}/{batch.total_hospitals}")
        except Exception as e:
            print(f"Error sending progress update: {e}")


processor = BatchProcessor()