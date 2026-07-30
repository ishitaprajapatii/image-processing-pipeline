import os
import json
import logging
from datetime import datetime

import redis
from PIL import Image
from celery import states
from celery.exceptions import Ignore

from .celery_app import celery_app
from .database import SessionLocal
from .models import Job, DeadLetterJob, JobStatus

logger = logging.getLogger(__name__)

OUTPUT_DIR = os.getenv("OUTPUT_DIR", "/data/outputs")
os.makedirs(OUTPUT_DIR, exist_ok=True)

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
JOB_UPDATES_CHANNEL = "job-updates"

# Plain sync redis client — Celery tasks run in a sync worker context,
# so no need for redis.asyncio here. One client, reused across tasks.
_redis_client = redis.Redis.from_url(REDIS_URL)

# Pillow's save() format names don't always match common file extensions.
_FORMAT_MAP = {"jpg": "JPEG", "jpeg": "JPEG", "png": "PNG", "webp": "WEBP"}


def _publish_update(job: Job):
    """
    Push the current job state onto a Redis pub/sub channel. The FastAPI
    process subscribes to this channel and forwards messages to any
    browser listening over SSE. If nobody's subscribed, publish is a
    no-op — pub/sub doesn't queue for offline subscribers, which is fine
    here since the DB row is always the source of truth on reconnect.
    """
    payload = {
        "type": "job_update",
        "id": job.id,
        "original_filename": job.original_filename,
        "status": job.status.value if hasattr(job.status, "value") else job.status,
        "target_format": job.target_format,
        "retries": job.retries,
        "output_path": job.output_path,
        "error_message": job.error_message,
        "created_at": job.created_at.isoformat() if job.created_at else None,
        "completed_at": job.completed_at.isoformat() if job.completed_at else None,
    }
    try:
        _redis_client.publish(JOB_UPDATES_CHANNEL, json.dumps(payload))
    except Exception:
        # Never let a pub/sub hiccup fail the actual processing task.
        logger.exception("Failed to publish job update for %s", job.id)


def _publish_reset():
    """
    Broadcast a 'history cleared' event so every browser tab with an open
    SSE connection clears its table immediately, instead of only the tab
    that clicked the button (which updates via the DELETE response) — the
    others would otherwise show stale rows until their next manual refresh.
    """
    try:
        _redis_client.publish(JOB_UPDATES_CHANNEL, json.dumps({"type": "reset"}))
    except Exception:
        logger.exception("Failed to publish reset event")


def _process_image(input_path: str, output_path: str, target_format: str,
                    resize_width, quality: int):
    """Resize (if requested), convert format, and compress in one pass."""
    pillow_format = _FORMAT_MAP.get(target_format.lower())
    if pillow_format is None:
        raise ValueError(f"Unsupported target format: {target_format}")

    with Image.open(input_path) as img:
        if resize_width and img.width > resize_width:
            ratio = resize_width / float(img.width)
            new_height = int(img.height * ratio)
            img = img.resize((resize_width, new_height), Image.LANCZOS)

        save_kwargs = {}
        if pillow_format == "JPEG":
            # JPEG has no alpha channel — flatten transparency onto white first.
            if img.mode in ("RGBA", "P"):
                img = img.convert("RGB")
            save_kwargs = {"quality": quality, "optimize": True}
        elif pillow_format == "WEBP":
            save_kwargs = {"quality": quality}
        elif pillow_format == "PNG":
            save_kwargs = {"optimize": True}

        img.save(output_path, pillow_format, **save_kwargs)


@celery_app.task(bind=True, name="app.tasks.process_image")
def process_image(self, job_id: str):
    db = SessionLocal()
    try:
        job = db.query(Job).filter(Job.id == job_id).first()
        if job is None:
            logger.error("Job %s not found", job_id)
            return

        job.status = JobStatus.processing
        job.retries = self.request.retries
        db.commit()
        _publish_update(job)

        output_filename = f"{job.id}.{job.target_format}"
        output_path = os.path.join(OUTPUT_DIR, output_filename)

        _process_image(job.input_path, output_path, job.target_format,
                        job.resize_width, job.quality)

        job.status = JobStatus.done
        job.output_path = output_path
        job.error_message = None
        job.completed_at = datetime.utcnow()
        db.commit()
        _publish_update(job)

    except Exception as exc:
        job = db.query(Job).filter(Job.id == job_id).first()
        max_retries = job.max_retries if job else 3

        if self.request.retries < max_retries:
            if job:
                job.status = JobStatus.queued
                job.retries = self.request.retries + 1
                job.error_message = str(exc)
                db.commit()
                _publish_update(job)
            db.close()
            # exponential backoff: 10s, 40s, 90s...
            raise self.retry(exc=exc, countdown=10 * (self.request.retries + 1) ** 2)

        # retries exhausted -> dead-letter queue
        if job:
            job.status = JobStatus.dead_letter
            job.error_message = str(exc)
            db.commit()

            db.add(DeadLetterJob(
                job_id=job.id,
                original_filename=job.original_filename,
                input_path=job.input_path,
                target_format=job.target_format,
                error_message=str(exc),
            ))
            db.commit()
            _publish_update(job)

        self.update_state(state=states.FAILURE, meta={"exc": str(exc)})
        raise Ignore()

    finally:
        db.close()