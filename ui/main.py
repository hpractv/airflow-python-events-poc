"""
POC harness UI — FastAPI on port 8081.

Endpoints:
  GET  /                       Serve harness HTML
  POST /upload                 Accept CSV, save to inbox, queue import job
  GET  /jobs/{id}              Job status + counts
  GET  /jobs/{id}/events       Outbox events for this job
  GET  /jobs/{id}/stream       SSE live feed of CloudEvents
"""
from __future__ import annotations
import asyncio
import json
import logging
import os
import uuid
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, File, UploadFile, HTTPException
from fastapi.responses import HTMLResponse
from sse_starlette.sse import EventSourceResponse
from sqlalchemy import create_engine, text

import subscriber as sub_module

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

INBOX_DIR = Path(os.environ.get("INBOX_DIR", "/data/inbox"))
DATABASE_URL = os.environ["OUTBOX_DATABASE_URL"]

engine = create_engine(DATABASE_URL, pool_pre_ping=True)


@asynccontextmanager
async def lifespan(app: FastAPI):
    loop = asyncio.get_running_loop()
    task = asyncio.create_task(sub_module.start_subscriber(loop))
    yield
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass


app = FastAPI(title="POC Harness UI", lifespan=lifespan)


@app.get("/", response_class=HTMLResponse)
async def index():
    html_path = Path(__file__).parent / "static" / "index.html"
    return HTMLResponse(content=html_path.read_text(encoding="utf-8"))


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.post("/upload")
async def upload(file: UploadFile = File(...)):
    if not file.filename or not file.filename.endswith(".csv"):
        raise HTTPException(status_code=400, detail="Only CSV files accepted")

    job_id = str(uuid.uuid4())
    INBOX_DIR.mkdir(parents=True, exist_ok=True)
    dest = INBOX_DIR / f"{job_id}.csv"
    dest.write_bytes(await file.read())

    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO import_jobs (id, filename, stored_path, status) "
                "VALUES (:id, :filename, :stored_path, 'queued')"
            ),
            {"id": job_id, "filename": file.filename, "stored_path": str(dest)},
        )

    return {"job_id": job_id, "filename": file.filename}


@app.get("/jobs/{job_id}")
async def get_job(job_id: str):
    with engine.connect() as conn:
        job = conn.execute(
            text("SELECT * FROM import_jobs WHERE id = :id"), {"id": job_id}
        ).fetchone()
        if not job:
            raise HTTPException(status_code=404, detail="Job not found")

        crud_counts = conn.execute(
            text(
                "SELECT operation, count(*) AS cnt FROM crud_operations "
                "WHERE job_id = :id GROUP BY operation"
            ),
            {"id": job_id},
        ).fetchall()

        event_counts = conn.execute(
            text(
                "SELECT status, count(*) AS cnt FROM outbox "
                "WHERE import_job_id = :id GROUP BY status"
            ),
            {"id": job_id},
        ).fetchall()

    return {
        "id": str(job.id),
        "filename": job.filename,
        "status": job.status,
        "row_count": job.row_count,
        "skipped_count": getattr(job, "skipped_count", None),
        "error": job.error,
        "created_at": job.created_at.isoformat() if job.created_at else None,
        "crud_counts": {r.operation: r.cnt for r in crud_counts},
        "event_counts": {r.status: r.cnt for r in event_counts},
    }


@app.get("/jobs/{job_id}/events")
async def get_job_events(job_id: str):
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT id, cloud_event, status, inserted_at, published_at, retry_count, last_error "
                "FROM outbox WHERE import_job_id = :id ORDER BY inserted_at"
            ),
            {"id": job_id},
        ).fetchall()

    return [
        {
            "id": str(r.id),
            "cloud_event": r.cloud_event,
            "status": r.status,
            "inserted_at": r.inserted_at.isoformat() if r.inserted_at else None,
            "published_at": r.published_at.isoformat() if r.published_at else None,
            "retry_count": r.retry_count,
            "last_error": r.last_error,
        }
        for r in rows
    ]


@app.get("/jobs/{job_id}/stream")
async def stream_events(job_id: str):
    queue = sub_module.subscribe(job_id)

    def _cloud_event_payload(cloud_event: dict) -> dict:
        attributes = {k: v for k, v in cloud_event.items() if k != "data" and v is not None}
        return {"attributes": attributes, "data": cloud_event.get("data", {})}

    def _published_payloads(seen_event_ids: set[str]) -> list[dict]:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT cloud_event FROM outbox "
                    "WHERE import_job_id = :id AND status = 'published' "
                    "ORDER BY inserted_at"
                ),
                {"id": job_id},
            ).fetchall()

        payloads: list[dict] = []
        for row in rows:
            cloud_event = row.cloud_event or {}
            event_id = cloud_event.get("id")
            if event_id and event_id in seen_event_ids:
                continue
            if event_id:
                seen_event_ids.add(event_id)
            payloads.append(_cloud_event_payload(cloud_event))
        return payloads

    async def generator():
        seen_event_ids: set[str] = set()
        try:
            for payload in _published_payloads(seen_event_ids):
                yield {"data": json.dumps(payload)}

            while True:
                try:
                    payload = await asyncio.wait_for(queue.get(), timeout=15.0)
                    attributes = payload.get("attributes") or {}
                    event_id = attributes.get("id")
                    if event_id and event_id in seen_event_ids:
                        continue
                    if event_id:
                        seen_event_ids.add(event_id)
                    yield {"data": json.dumps(payload)}
                except asyncio.TimeoutError:
                    backfill = _published_payloads(seen_event_ids)
                    if backfill:
                        for payload in backfill:
                            yield {"data": json.dumps(payload)}
                        continue
                    yield {"data": json.dumps({"heartbeat": True})}
        except asyncio.CancelledError:
            pass
        finally:
            sub_module.unsubscribe(job_id, queue)

    return EventSourceResponse(generator())
