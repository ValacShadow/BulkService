import pytest
from fastapi.testclient import TestClient
from unittest.mock import patch, AsyncMock
import json
from app.main import app
from app.models import BatchRecord, HospitalRecord, BatchStatus, HospitalStatus

@pytest.fixture
def client():
    return TestClient(app)


class TestAPI:
    
    def test_health_check(self, client):
        """Test health endpoint"""
        response = client.get("/health")
        assert response.status_code == 200
        assert response.json() == {"status": "healthy"}
    
    