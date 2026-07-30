import os
import json
import hashlib
import asyncio
import uuid

import redis.asyncio as aioredis
from fastapi import FastAPI, UploadFile, File, Form, Depends, HTTPException, Header, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.util import get_remote_address
from slowapi.errors import RateLimitExceeded

from .database import Base, engine, get_db
from .models import Job, DeadLetterJob, JobStatus
from .schemas import JobOut, DeadLetterOut
from .celery_app import celery_app
from .tasks import process_image, _publish_update, _publish_reset, JOB_UPDATES_CHANNEL, REDIS_URL

UPLOAD_DIR = os.getenv("UPLOAD_DIR", "/data/uploads")
os.makedirs(UPLOAD_DIR, exist_ok=True)

API_KEY = os.getenv("API_KEY")
if not API_KEY:
    # Don't fail silently open — force whoever's deploying this to set a key.
    # For local dev without one set, fall back to a well-known dev key so
    # `docker compose up` still works out of the box, but make it loud.
    API_KEY = "dev-only-key-change-me"
    print(
        "\n*** WARNING: API_KEY env var not set — using an insecure default. "
        "Set API_KEY before deploying anywhere reachable by others. ***\n"
    )

Base.metadata.create_all(bind=engine)

app = FastAPI(title="Transcoding Pipeline API")

# IP-based rate limiting. Keyed by remote address — simplest option, with
# a known caveat: behind a reverse proxy/load balancer, every request can
# appear to come from the proxy's IP unless X-Forwarded-For is configured
# and trusted, which isn't set up here.
limiter = Limiter(key_func=get_remote_address)
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

# Simple one-page frontend runs on a different port/origin during dev.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


async def verify_api_key(
    request: Request,
    x_api_key: str | None = Header(default=None),
):
    """
    Accepts the key either as an `X-API-Key` header (normal fetch/XHR calls)
    or an `api_key` query param (needed for the SSE endpoint and the
    <a href> download link, since browsers don't let EventSource or plain
    navigation set custom headers).
    """
    provided = x_api_key or request.query_params.get("api_key")
    if provided != API_KEY:
        raise HTTPException(status_code=401, detail="Missing or invalid API key")


@app.post("/jobs/upload", response_model=JobOut, dependencies=[Depends(verify_api_key)])
@limiter.limit("100/minute")
async def upload_job(
    request: Request,
    file: UploadFile = File(...),
    target_format: str = Form("jpeg"),
    resize_width: int | None = Form(None),
    quality: int = Form(85),
    db: Session = Depends(get_db),
):
    file_bytes = await file.read()
    file_hash = hashlib.sha256(file_bytes).hexdigest()

    # Normalize: NULL != NULL in SQL, so a nullable resize_width would
    # silently defeat the unique constraint below. 0 means "no resize",
    # which _process_image already treats as falsy/no-op, so behavior
    # is unchanged — this only affects the dedup key.
    normalized_resize_width = resize_width or 0

    # Idempotency check: same file + same processing params = same job.
    # Different format/resize/quality on the same image is intentionally
    # a distinct job (e.g. cat.jpg->JPEG@q80 vs cat.jpg->WEBP@q80).
    existing = (
        db.query(Job)
        .filter(
            Job.file_hash == file_hash,
            Job.target_format == target_format,
            Job.resize_width == normalized_resize_width,
            Job.quality == quality,
        )
        .first()
    )
    if existing:
        return existing

    job_id = str(uuid.uuid4())
    ext = os.path.splitext(file.filename)[1]
    input_path = os.path.join(UPLOAD_DIR, f"{job_id}{ext}")

    with open(input_path, "wb") as f:
        f.write(file_bytes)

    job = Job(
        id=job_id,
        original_filename=file.filename,
        input_path=input_path,
        file_hash=file_hash,
        target_format=target_format,
        resize_width=normalized_resize_width,
        quality=quality,
        status=JobStatus.queued,
    )
    db.add(job)
    try:
        db.commit()
    except IntegrityError:
        # Two identical uploads landed here at nearly the same time and
        # both passed the "does this exist?" check before either committed
        # — the check-then-insert above isn't atomic. The DB-level unique
        # constraint is the real guard; on conflict, just return whichever
        # row won the race instead of creating a duplicate.
        db.rollback()
        os.remove(input_path)
        existing = (
            db.query(Job)
            .filter(
                Job.file_hash == file_hash,
                Job.target_format == target_format,
                Job.resize_width == normalized_resize_width,
                Job.quality == quality,
            )
            .first()
        )
        if existing:
            return existing
        raise HTTPException(status_code=500, detail="Failed to create job")

    db.refresh(job)

    # Let anyone listening on the SSE stream know a new job exists,
    # so the frontend can add a row without a manual refresh.
    _publish_update(job)

    # Return to the caller immediately (202-style) — the web server never blocks
    # on the actual processing; that happens on a worker pulled off the Redis queue.
    process_image.apply_async(args=[job.id], task_id=job.id)

    return job


@app.get("/jobs", response_model=list[JobOut], dependencies=[Depends(verify_api_key)])
def list_jobs(db: Session = Depends(get_db)):
    return db.query(Job).order_by(Job.created_at.desc()).all()


@app.get("/jobs/stream", dependencies=[Depends(verify_api_key)])
async def stream_job_updates(request: Request):
    """
    Server-Sent Events stream. Every time a Celery worker changes a job's
    status, it publishes on the `job-updates` Redis channel; this endpoint
    subscribes and forwards each message to the browser as it arrives, so
    the frontend no longer has to poll GET /jobs on a timer.

    NOTE: this must be declared BEFORE GET /jobs/{job_id} below. FastAPI
    matches routes in declaration order, so if /jobs/{job_id} came first,
    a request for /jobs/stream would match it with job_id="stream" and
    404 instead of ever reaching this handler.
    """
    redis_client = aioredis.from_url(REDIS_URL)
    pubsub = redis_client.pubsub()
    await pubsub.subscribe(JOB_UPDATES_CHANNEL)

    async def event_generator():
        try:
            while True:
                if await request.is_disconnected():
                    break
                message = await pubsub.get_message(
                    ignore_subscribe_messages=True, timeout=15
                )
                if message is not None:
                    data = message["data"]
                    if isinstance(data, bytes):
                        data = data.decode("utf-8")
                    yield f"data: {data}\n\n"
                else:
                    # Heartbeat comment keeps proxies/load balancers from
                    # closing the connection during quiet periods.
                    yield ": keep-alive\n\n"
        finally:
            await pubsub.unsubscribe(JOB_UPDATES_CHANNEL)
            await pubsub.close()
            await redis_client.close()

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",  # disable nginx buffering, if present
        },
    )


@app.get("/jobs/{job_id}", response_model=JobOut, dependencies=[Depends(verify_api_key)])
def get_job(job_id: str, db: Session = Depends(get_db)):
    job = db.query(Job).filter(Job.id == job_id).first()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return job


@app.get("/jobs/{job_id}/download", dependencies=[Depends(verify_api_key)])
def download_job(job_id: str, db: Session = Depends(get_db)):
    job = db.query(Job).filter(Job.id == job_id).first()
    if not job or job.status != JobStatus.done or not job.output_path:
        raise HTTPException(status_code=404, detail="Output not ready")
    from fastapi.responses import FileResponse
    return FileResponse(job.output_path, filename=os.path.basename(job.output_path))


@app.get("/dlq", response_model=list[DeadLetterOut], dependencies=[Depends(verify_api_key)])
def list_dead_letters(db: Session = Depends(get_db)):
    return db.query(DeadLetterJob).order_by(DeadLetterJob.failed_at.desc()).all()


@app.post("/dlq/{dlq_id}/replay", response_model=JobOut, dependencies=[Depends(verify_api_key)])
def replay_dead_letter(dlq_id: str, db: Session = Depends(get_db)):
    dlq_entry = db.query(DeadLetterJob).filter(DeadLetterJob.id == dlq_id).first()
    if not dlq_entry:
        raise HTTPException(status_code=404, detail="Dead-letter entry not found")

    job = db.query(Job).filter(Job.id == dlq_entry.job_id).first()
    if not job:
        raise HTTPException(status_code=404, detail="Original job no longer exists")

    job.status = JobStatus.queued
    job.retries = 0
    job.error_message = None
    db.commit()
    db.refresh(job)
    _publish_update(job)

    process_image.apply_async(args=[job.id], task_id=None)
    return job


@app.delete("/jobs/reset", dependencies=[Depends(verify_api_key)])
def reset_history(db: Session = Depends(get_db)):
    """
    Clears job history: deletes all rows from `jobs` and `dead_letter_jobs`.
    Does not touch files already written to OUTPUT_DIR/UPLOAD_DIR on disk —
    only the DB records disappear. Broadcasts a 'reset' event over SSE so
    every open tab clears its table immediately, not just the caller's.
    """
    jobs_deleted = db.query(Job).delete()
    dlq_deleted = db.query(DeadLetterJob).delete()
    db.commit()

    _publish_reset()

    return {"jobs_deleted": jobs_deleted, "dead_letter_jobs_deleted": dlq_deleted}


@app.get("/health")
def health():
    # Deliberately unauthenticated — used by container orchestrators /
    # load balancers for liveness checks, which won't have the API key.
    return {"status": "ok"}