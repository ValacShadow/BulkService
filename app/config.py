import os
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    # API Configuration
    hospital_api_base: str = "https://hospital-directory.onrender.com"
    api_timeout: int = 20
    
    # Processing Configuration
    max_csv_rows: int = 20
    concurrent_chunks: int = 5
    chunk_delay: float = 0.5
    max_retries: int = 3
    retry_backoff: int = 2

    # Storage Configuration
    redis_url: str = "redis://localhost:6379"
    batch_retention_days: int = 7
    
    # Rate Limiting
    rate_limit_requests: int = 20
    rate_limit_period: int = 1
    
    class Config:
        env_file = ".env"


settings = Settings()