# Image Processing Pipeline

Upload one or more images → API returns instantly with a job id per file →
a Celery worker picks each job off a Redis queue and resizes/converts/
compresses it with Pillow → status is polled live from a one-page React
frontend. Failed jobs retry with exponential backoff, then land in a
dead-letter table for inspection and manual replay.

## Stack
FastAPI · Celery · Redis · PostgreSQL · SQLAlchemy · Pillow · React (CDN, single file, no build step)

---

## 1. Prerequisites
- **Docker Desktop** installed and running (check the tray icon says
  "running" before continuing — this is the most common thing that trips
  people up).
- Python 3 available on your machine (only needed to serve the frontend's
  static file — no packages required for that part).

## 2. Start the backend

```bash
cd transcoding-pipeline
docker compose up --build
```

Wait for the `api` container's log line: `Uvicorn running on http://0.0.0.0:8000`.
First run takes a couple of minutes (installing dependencies into the image).

This starts 5 containers:
| Service    | What it does                                   | URL |
|------------|--------------------------------------------------|-----|
| `api`      | FastAPI — accepts uploads, serves job status     | http://localhost:8000 (docs at `/docs`) |
| `worker`   | Celery worker — runs the actual image processing | — |
| `postgres` | Stores job records                               | — |
| `redis`    | Message broker/queue between api and worker      | — |
| `flower`   | Live queue monitoring UI                         | http://localhost:5555 |

Sanity check it's alive:
```bash
curl http://localhost:8000/health
# {"status":"ok"}
```

## 3. Start the frontend

Separate terminal — leave the `docker compose` one running.

```bash
cd transcoding-pipeline/frontend
python3 -m http.server 5500
```

Open `http://localhost:5500` in your browser.

If your API isn't running on `localhost:8000`, add this line above the main
`<script>` tag in `index.html`:
```html
<script>window.API_BASE = "http://your-host:8000";</script>
```

## 4. Use it

1. Drag one or more images into the drop zone (or click it to browse) —
   multiple files are supported, they all queue up together.
2. Pick a target format (jpeg / png / webp), optionally a resize width,
   and a quality level.
3. Click **submit** — jobs appear instantly with status `queued`.
4. The table polls every 3 seconds and updates each job's status on its
   own: `queued → processing → done` (or `failed` / `dead_letter`).
5. Click **download** next to any completed job to get the processed file.

## 5. Watch it work under the hood

```bash
docker compose logs -f worker
```
Shows the Celery worker actually picking up and processing each job.

Flower (`http://localhost:5555`) shows queued/active/failed tasks live —
useful for demonstrating the queue mechanics without reading logs.

## 6. Test the failure path

Rename a `.txt` file to `.jpg` and upload it. Pillow will fail to open it,
you'll see retries in the worker log with growing delays (10s, 40s, 90s),
then it lands in the dead-letter queue:

```bash
curl http://localhost:8000/dlq
```

Replay it once you're ready:
```bash
curl -X POST http://localhost:8000/dlq/{dlq_id}/replay
```

## 7. Shut down

```bash
docker compose down        # stop containers
docker compose down -v     # also wipe Postgres/Redis data for a clean slate
```

---

## API reference

| Method | Path                   | Purpose                                       |
|--------|------------------------|------------------------------------------------|
| POST   | `/jobs/upload`         | Upload one file, starts a job                   |
| GET    | `/jobs`                | List all jobs                                   |
| GET    | `/jobs/{id}`           | Poll one job's status                           |
| GET    | `/jobs/{id}/download`  | Download the processed output                   |
| GET    | `/dlq`                 | List dead-lettered (permanently failed) jobs     |
| POST   | `/dlq/{id}/replay`     | Requeue a dead-lettered job                      |

## Design notes / talking points

- **Non-blocking uploads**: the API saves the file and enqueues the task —
  it never processes the image inline, so `POST /jobs/upload` returns
  instantly regardless of file size or how many files you send.
- **Retries with backoff**: a failed job retries up to `max_retries`
  (default 3) with increasing delay, instead of hammering immediately again.
- **Dead-letter queue**: once retries are exhausted, the job is marked
  `dead_letter` and copied into a separate table with its error — nothing
  fails silently, and `/dlq/{id}/replay` lets you requeue it manually.
- **`task_acks_late=True`**: a task is only acknowledged after it finishes,
  so a worker crash mid-job gets redelivered instead of losing the job.
- **`worker_prefetch_multiplier=1`**: stops one worker from hoarding a
  batch of jobs while others sit idle — keeps queueing fair under load.
- **Known limitation**: the upload endpoint is `async def` but writes the
  file with a blocking synchronous call, which briefly blocks the event
  loop on large files. Worth mentioning proactively if asked about
  concurrency — the fix is offloading that write via `run_in_threadpool`
  or `aiofiles`.

## Not included (natural next steps)
- Object storage (S3/MinIO) instead of local disk volumes
- Webhook callbacks instead of polling
- Idempotency (deduping re-uploads of the same file via content hash)
- Auth on the API