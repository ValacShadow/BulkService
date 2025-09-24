import pytest
import asyncio
from unittest.mock import patch, Mock, AsyncMock, MagicMock, call
from app.models import BatchRecord, HospitalRecord, HospitalStatus, BatchStatus
from app.batch_processor import BatchProcessor

@pytest.mark.asyncio
class TestIntegration:
    """Integration tests for end-to-end workflows"""
    
    async def test_full_workflow_success(self):
        """Test complete workflow from CSV upload to activation"""
        # Create batch
        batch = BatchRecord(
            batch_id="test-int-batch",
            total_hospitals=3,
            csv_hash="inthash",
            hospitals=[
                HospitalRecord(row=2, name="Hospital 1", address="Addr 1"),
                HospitalRecord(row=3, name="Hospital 2", address="Addr 2"),
                HospitalRecord(row=4, name="Hospital 3", address="Addr 3")
            ]
        )
        
        # Create processor
        processor = BatchProcessor()
        
        # Mock the HTTP client
        with patch('app.batch_processor.httpx.AsyncClient') as mock_client_class:
            # Create mock client instance
            mock_client = MagicMock()
            mock_client.__aenter__ = AsyncMock(return_value=mock_client)
            mock_client.__aexit__ = AsyncMock(return_value=None)
            mock_client_class.return_value = mock_client
            
            # Mock hospital creation responses
            async def mock_post(*args, **kwargs):
                # Extract hospital number from the payload
                if 'json' in kwargs:
                    name = kwargs['json'].get('name', '')
                    if 'Hospital 1' in name:
                        resp = Mock(status_code=201)
                        resp.json.return_value = {"id": 101}
                    elif 'Hospital 2' in name:
                        resp = Mock(status_code=201)
                        resp.json.return_value = {"id": 102}
                    else:
                        resp = Mock(status_code=201)
                        resp.json.return_value = {"id": 103}
                    return resp
                return Mock(status_code=201, json=lambda: {"id": 100})
            
            mock_client.post = mock_post
            
            # Mock activation response
            async def mock_patch(*args, **kwargs):
                return Mock(status_code=200)
            
            mock_client.patch = mock_patch
            
            # Mock storage - use a function instead of side_effect list
            with patch('app.batch_processor.storage') as mock_storage:
                # Create a copy of batch that we'll update during processing
                processing_batch = batch.model_copy(deep=True)
                
                async def mock_get_batch(batch_id):
                    return processing_batch
                
                mock_storage.get_batch = mock_get_batch
                mock_storage.update_batch = AsyncMock()
                
                # Track hospital status updates
                async def mock_update_hospital_status(batch_id, row, status, **kwargs):
                    # Update the processing_batch to simulate real behavior
                    for h in processing_batch.hospitals:
                        if h.row == row:
                            h.status = status
                            if 'hospital_id' in kwargs:
                                h.hospital_id = kwargs['hospital_id']
                            if 'error_message' in kwargs:
                                h.error_message = kwargs['error_message']
                    
                    # Update batch counters
                    processing_batch.processed_hospitals = sum(
                        1 for h in processing_batch.hospitals 
                        if h.status != HospitalStatus.PENDING
                    )
                    processing_batch.failed_hospitals = sum(
                        1 for h in processing_batch.hospitals 
                        if h.status == HospitalStatus.FAILED
                    )
                
                mock_storage.update_hospital_status = mock_update_hospital_status
                
                # Mock websocket manager
                with patch('app.batch_processor.manager') as mock_manager:
                    mock_manager.broadcast = AsyncMock()
                    
                    # Process batch
                    await processor.process_batch("test-int-batch")
            
            # Verify results
            assert processing_batch.processed_hospitals == 3
            assert processing_batch.failed_hospitals == 0
            
            # Check that all hospitals were activated
            for hospital in processing_batch.hospitals:
                assert hospital.status == HospitalStatus.CREATED_AND_ACTIVATED
                assert hospital.hospital_id is not None
    
    async def test_partial_failure_workflow(self):
        """Test workflow with some failures"""
        batch = BatchRecord(
            batch_id="partial-batch",
            total_hospitals=3,
            csv_hash="partialhash",
            hospitals=[
                HospitalRecord(row=2, name="H1", address="A1"),
                HospitalRecord(row=3, name="H2", address="A2"),  # This will fail
                HospitalRecord(row=4, name="H3", address="A3")
            ]
        )
        
        processor = BatchProcessor()
        
        with patch('app.batch_processor.httpx.AsyncClient') as mock_client_class:
            mock_client = MagicMock()
            mock_client.__aenter__ = AsyncMock(return_value=mock_client)
            mock_client.__aexit__ = AsyncMock(return_value=None)
            mock_client_class.return_value = mock_client
            
            # Mock mixed responses
            async def mock_post(*args, **kwargs):
                name = kwargs.get('json', {}).get('name', '')
                if name == 'H1':
                    return Mock(status_code=201, json=lambda: {"id": 201})
                elif name == 'H2':
                    return Mock(status_code=500, text="Server error")
                else:
                    return Mock(status_code=201, json=lambda: {"id": 203})
            
            mock_client.post = mock_post
            mock_client.patch = AsyncMock(return_value=Mock(status_code=200))
            
            with patch('app.batch_processor.storage') as mock_storage:
                processing_batch = batch.model_copy(deep=True)
                
                mock_storage.get_batch = AsyncMock(return_value=processing_batch)
                mock_storage.update_batch = AsyncMock()
                
                async def mock_update_hospital_status(batch_id, row, status, **kwargs):
                    for h in processing_batch.hospitals:
                        if h.row == row:
                            h.status = status
                            if 'hospital_id' in kwargs:
                                h.hospital_id = kwargs['hospital_id']
                            if 'error_message' in kwargs:
                                h.error_message = kwargs['error_message']
                    
                    processing_batch.processed_hospitals = sum(
                        1 for h in processing_batch.hospitals 
                        if h.status not in [HospitalStatus.PENDING]
                    )
                    processing_batch.failed_hospitals = sum(
                        1 for h in processing_batch.hospitals 
                        if h.status == HospitalStatus.FAILED
                    )
                
                mock_storage.update_hospital_status = mock_update_hospital_status
                
                with patch('app.batch_processor.manager') as mock_manager:
                    mock_manager.broadcast = AsyncMock()
                    
                    await processor.process_batch("partial-batch")
            
            # Verify results
            assert processing_batch.processed_hospitals == 3
            assert processing_batch.failed_hospitals == 1
            
            # Check individual hospital statuses
            assert processing_batch.hospitals[0].status == HospitalStatus.CREATED_AND_ACTIVATED
            assert processing_batch.hospitals[1].status == HospitalStatus.FAILED
            assert processing_batch.hospitals[2].status == HospitalStatus.CREATED_AND_ACTIVATED