import os
from celery import Celery

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")

celery_app = Celery(
    "transcoding_pipeline",
    broker=REDIS_URL,
    backend=REDIS_URL,
    include=["app.tasks"],
)

celery_app.conf.update(
    task_acks_late=True,  # don't ack until task finishes -> survives worker crash
    worker_prefetch_multiplier=1,  # one job at a time per worker slot -> fair queueing
    task_reject_on_worker_lost=True,
    result_expires=3600,
)
