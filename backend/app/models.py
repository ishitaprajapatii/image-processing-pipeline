import uuid
import enum
from datetime import datetime

from sqlalchemy import Column, String, DateTime, Integer, Text, Enum, UniqueConstraint
from .database import Base


class JobStatus(str, enum.Enum):
    queued = "queued"
    processing = "processing"
    done = "done"
    failed = "failed"
    dead_letter = "dead_letter"


class Job(Base):
    __tablename__ = "jobs"
    __table_args__ = (
        # Dedup key: identical file + identical processing params = same job.
        # Same image with a different format/resize/quality is a distinct
        # job on purpose (cat.jpg -> JPEG@q80 is not cat.jpg -> WEBP@q80).
        UniqueConstraint(
            "file_hash", "target_format", "resize_width", "quality",
            name="uq_job_dedup_key",
        ),
    )

    id = Column(String, primary_key=True, default=lambda: str(uuid.uuid4()))
    original_filename = Column(String, nullable=False)
    input_path = Column(String, nullable=False)
    output_path = Column(String, nullable=True)
    file_hash = Column(String, nullable=False, index=True)
    status = Column(Enum(JobStatus), default=JobStatus.queued, nullable=False)
    target_format = Column(String, default="jpeg")
    # 0 means "no resize requested" rather than NULL — Postgres unique
    # constraints treat NULL != NULL, which would silently defeat dedup
    # for every upload that didn't request a resize.
    resize_width = Column(Integer, nullable=False, default=0)
    quality = Column(Integer, default=85)
    retries = Column(Integer, default=0)
    max_retries = Column(Integer, default=3)
    error_message = Column(Text, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    # Set once, only when status becomes 'done' — this is "when the output
    # became ready to download", distinct from updated_at (which also
    # changes on every retry/dead-letter transition, not just completion).
    completed_at = Column(DateTime, nullable=True)


class DeadLetterJob(Base):
    """Jobs that exhausted retries — parked here for inspection / manual replay."""

    __tablename__ = "dead_letter_jobs"

    id = Column(String, primary_key=True, default=lambda: str(uuid.uuid4()))
    job_id = Column(String, nullable=False)
    original_filename = Column(String, nullable=False)
    input_path = Column(String, nullable=False)
    target_format = Column(String, default="jpeg")
    error_message = Column(Text, nullable=True)
    failed_at = Column(DateTime, default=datetime.utcnow)