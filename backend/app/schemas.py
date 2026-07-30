from datetime import datetime
from typing import Optional
from pydantic import BaseModel


class JobOut(BaseModel):
    id: str
    original_filename: str
    status: str
    target_format: str
    retries: int
    output_path: Optional[str] = None
    error_message: Optional[str] = None
    created_at: datetime
    updated_at: datetime
    completed_at: Optional[datetime] = None

    class Config:
        from_attributes = True


class DeadLetterOut(BaseModel):
    id: str
    job_id: str
    original_filename: str
    target_format: str
    error_message: Optional[str] = None
    failed_at: datetime

    class Config:
        from_attributes = True