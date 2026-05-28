"""
Local E2E test — full pipeline without Docker.

Simulates the two Airflow DAGs inline:
  - _run_ingest_once()  mirrors file_ingest_dag  (process_import)
  - _run_publish_once() mirrors outbox_publish_dag (mock send → mark published)

Requires:
  - OUTBOX_DATABASE_URL pointing at a reachable Postgres instance
  - RUN_E2E_TESTS=1

Run:
  RUN_E2E_TESTS=1 OUTBOX_DATABASE_URL=<url> pytest tests/e2e/test_harness_local.py -v -m e2e_local
"""
from __future__ import annotations

import csv
import os
from datetime import datetime, timezone

import pytest
from sqlalchemy import text

pytestmark = pytest.mark.e2e_local


# ---------------------------------------------------------------------------
# DAG simulators
# ---------------------------------------------------------------------------


def _run_ingest_once(engine):
    """Process one queued import job — mirrors file_ingest_dag._ingest()."""
    import population.db as db_module
    from population.import_processor import process_import

    # Point the db module at the test engine for this call.
    if hasattr(db_module.get_engine, "cache_clear"):
        db_module.get_engine.cache_clear()
    db_module.get_engine = lambda: engine  # type: ignore[assignment]

    with engine.connect() as conn:
        row = conn.execute(
            text(
                "SELECT id::text AS id, stored_path FROM import_jobs "
                "WHERE status = 'queued' ORDER BY created_at LIMIT 1"
            )
        ).fetchone()
        if row is None:
            return None
        return process_import(row.id, row.stored_path, conn)


def _run_publish_once(engine):
    """Publish pending outbox events — mirrors outbox_publish_dag (mock send).

    Instead of calling the real Event Hub, we mark all pending rows as
    'published' in a single transaction, which is what the DAG would do on
    a successful batch send.
    """
    now = datetime.now(timezone.utc)
    with engine.begin() as conn:
        rows = conn.execute(
            text(
                "SELECT id FROM outbox WHERE status = 'pending' "
                "ORDER BY inserted_at FOR UPDATE SKIP LOCKED LIMIT 100"
            )
        ).fetchall()
        if not rows:
            return 0
        ids = [str(r.id) for r in rows]
        conn.execute(
            text(
                "UPDATE outbox SET status='published', published_at=:now "
                "WHERE id = ANY(CAST(:ids AS uuid[]))"
            ),
            {"now": now, "ids": ids},
        )
    return len(ids)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_FIELDNAMES = [
    "id", "firstName", "lastName", "zipCode", "streetAddress",
    "city", "state", "number", "gender", "middleName",
]


def _write_csv(path, n: int):
    rows = [
        {
            "id": f"e2e-person-{i:04d}",
            "firstName": f"E2EFirst{i}",
            "lastName": f"E2ELast{i}",
            "zipCode": f"9{i:04d}",
            "streetAddress": f"E2E{i} Test Ave",
            "city": "TestCity",
            "state": "TX",
            "number": str(i),
            "gender": "M",
            "middleName": "",
        }
        for i in range(n)
    ]
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=_FIELDNAMES)
        writer.writeheader()
        writer.writerows(rows)


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


@pytest.mark.usefixtures("clean_e2e_db")
async def test_upload_ingest_publish_pipeline(e2e_client, pg_e2e_engine, tmp_path):
    """
    Full local E2E pipeline:
      1. POST /upload → job_id
      2. Ingest DAG (inline) → population + outbox populated
      3. GET /jobs/{id} → status=done, crud_counts.add==10
      4. Publish DAG (mock send) → 10 events published
      5. GET /jobs/{id} → event_counts.published==10
    """
    os.environ.setdefault("DEFAULT_EVENT_SOURCE", "/poc-events")
    client, _ = e2e_client

    csv_path = tmp_path / "e2e_pipeline.csv"
    _write_csv(csv_path, 10)

    # --- Upload ---
    with open(csv_path, "rb") as f:
        resp = await client.post("/upload", files={"file": ("e2e_pipeline.csv", f, "text/csv")})
    assert resp.status_code == 200, resp.text
    job_id = resp.json()["job_id"]
    assert job_id

    # --- Simulate ingest DAG ---
    result = _run_ingest_once(pg_e2e_engine)
    assert result is not None, "No queued job found; ingest did not pick up the job"
    assert result["row_count"] == 10

    # --- Verify job status via API ---
    resp = await client.get(f"/jobs/{job_id}")
    assert resp.status_code == 200
    job = resp.json()
    assert job["status"] == "done", f"Job not done: {job}"
    assert job["crud_counts"].get("add", 0) == 10, f"Expected 10 adds: {job['crud_counts']}"

    # --- Simulate publish DAG (mock send) ---
    n_published = _run_publish_once(pg_e2e_engine)
    assert n_published == 10, f"Expected 10 events published, got {n_published}"

    # --- Verify event counts via API ---
    resp = await client.get(f"/jobs/{job_id}")
    assert resp.status_code == 200
    job = resp.json()
    ec = job.get("event_counts", {})
    assert ec.get("published", 0) == 10, f"Expected 10 published events: {ec}"
    assert ec.get("pending", 0) == 0, f"Expected 0 pending events: {ec}"


@pytest.mark.usefixtures("clean_e2e_db")
async def test_job_events_endpoint_returns_outbox_rows(e2e_client, pg_e2e_engine, tmp_path):
    """
    GET /jobs/{id}/events returns structured outbox rows with correct CloudEvent
    attributes and import_job_id correlation.
    """
    os.environ.setdefault("DEFAULT_EVENT_SOURCE", "/poc-events")
    client, _ = e2e_client

    csv_path = tmp_path / "e2e_events.csv"
    _write_csv(csv_path, 3)

    with open(csv_path, "rb") as f:
        resp = await client.post("/upload", files={"file": ("e2e_events.csv", f, "text/csv")})
    assert resp.status_code == 200
    job_id = resp.json()["job_id"]

    _run_ingest_once(pg_e2e_engine)

    resp = await client.get(f"/jobs/{job_id}/events")
    assert resp.status_code == 200
    events = resp.json()
    assert len(events) == 3, f"Expected 3 outbox rows, got {len(events)}"

    for ev in events:
        assert ev["status"] == "pending"
        ce = ev["cloud_event"]
        assert ce["type"] == "io.mktp/population/person-added/1"
        assert ce["subject"].startswith("person/")
        assert ce["partitionkey"] == ce["subject"]
        assert ce["data"]["import_job_id"] == job_id


@pytest.mark.usefixtures("clean_e2e_db")
async def test_upload_returns_404_for_unknown_job(e2e_client, pg_e2e_engine):
    """GET /jobs/{id} returns 404 for a non-existent job_id."""
    client, _ = e2e_client
    resp = await client.get("/jobs/00000000-0000-0000-0000-000000000000")
    assert resp.status_code == 404
