import pytest
from unittest.mock import AsyncMock, Mock, patch
from app.batch_processor import BatchProcessor
from app.models import BatchRecord, HospitalRecord, HospitalStatus

@pytest.mark.asyncio
async def test_process_hospital_success():
    """Test processing a single hospital successfully"""
    processor = BatchProcessor()
    
    # Create mock client
    mock_client = AsyncMock()
    mock_response = Mock(status_code=201)
    mock_response.json.return_value = {"id": 123}
    mock_client.post.return_value = mock_response
    
    # Create hospital
    hospital = HospitalRecord(row=2, name="Test Hospital", address="Test Address")
    
    # Mock storage
    with patch('app.batch_processor.storage') as mock_storage:
        mock_storage.update_hospital_status = AsyncMock()
        
        # Process hospital
        await processor.process_hospital(mock_client, hospital, "test-batch")
        
        # Verify API was called
        mock_client.post.assert_called_once()
        
        # Verify status was updated to success
        final_call = mock_storage.update_hospital_status.call_args_list[-1]
        assert final_call.kwargs['hospital_id'] == 123

@pytest.mark.asyncio
async def test_activate_batch_success():
    """Test batch activation"""
    processor = BatchProcessor()
    
    mock_client = AsyncMock()
    mock_client.patch.return_value = Mock(status_code=200)
    
    with patch('app.batch_processor.storage') as mock_storage:
        batch = BatchRecord(
            batch_id="test-batch",
            total_hospitals=1,
            csv_hash="hash",
            hospitals=[
                HospitalRecord(
                    row=2, 
                    name="H1", 
                    address="A1", 
                    status=HospitalStatus.CREATED_NOT_ACTIVATED
                )
            ]
        )
        mock_storage.get_batch = AsyncMock(return_value=batch)
        mock_storage.update_batch = AsyncMock()
        
        result = await processor.activate_batch(mock_client, "test-batch")
        
        assert result == True
        assert batch.batch_activated == True
        assert batch.hospitals[0].status == HospitalStatus.CREATED_AND_ACTIVATED