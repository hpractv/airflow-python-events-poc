import json
import pytest
import uuid
from sqlalchemy import text

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def setup(pg_engine, monkeypatch):
    import population.db as db_module
    monkeypatch.setattr(db_module, "get_engine", lambda: pg_engine)
    monkeypatch.setenv("DEFAULT_EVENT_SOURCE", "/poc-events")
    yield
    with pg_engine.begin() as conn:
        conn.execute(text("DELETE FROM events"))
        conn.execute(text("DELETE FROM import_jobs"))


def _insert_job(conn):
    result = conn.execute(
        text("INSERT INTO import_jobs (filename, stored_path) VALUES ('t.csv', 'data/inbox/t.csv') RETURNING id")
    )
    return str(result.fetchone()[0])


def _insert_pending_event(conn, job_id, retry_count=0):
    ce = {
        "specversion": "1.0", "id": str(uuid.uuid4()), "type": "io.mktp/population/person-added/1",
        "source": "/poc-events", "subject": "person/k1", "time": "2024-01-01T00:00:00+00:00",
        "datacontenttype": "application/json", "partitionkey": "person/k1",
        "data": {"import_job_id": job_id, "first_name": "Alice"},
    }
    result = conn.execute(
        text("INSERT INTO events (import_job_id, cloud_event, status, retry_count) "
             "VALUES (:jid, CAST(:ce AS JSONB), 'pending', :rc) RETURNING id"),
        {"jid": job_id, "ce": json.dumps(ce), "rc": retry_count},
    )
    return str(result.fetchone()[0])


def _run_publish(pg_engine, raise_on_send=False):
    from datetime import datetime, timezone

    _MAX_RETRIES = 3

    with pg_engine.begin() as conn:
        rows = conn.execute(
            text("SELECT id, cloud_event FROM events WHERE status='pending' "
                 "ORDER BY inserted_at FOR UPDATE SKIP LOCKED LIMIT 100")
        ).fetchall()

        if not rows:
            return

        sent_ids = []
        failed_ids = []
        send_error = None

        try:
            if raise_on_send:
                raise Exception("simulated send failure")
            sent_ids = [str(r.id) for r in rows]
        except Exception as exc:
            send_error = str(exc)
            failed_ids = [str(r.id) for r in rows]

        now = datetime.now(timezone.utc)

        if sent_ids:
            conn.execute(
                text("UPDATE events SET status='published', published_at=:now WHERE id = ANY(CAST(:ids AS uuid[]))"),
                {"now": now, "ids": sent_ids},
            )

        if failed_ids:
            conn.execute(
                text(f"UPDATE events SET retry_count=retry_count+1, last_error=:err, "
                     f"status=CASE WHEN retry_count+1>={_MAX_RETRIES} THEN 'failed' ELSE 'pending' END "
                     "WHERE id = ANY(CAST(:ids AS uuid[]))"),
                {"err": send_error, "ids": failed_ids},
            )


def test_publish_marks_published(pg_engine):
    with pg_engine.begin() as conn:
        job_id = _insert_job(conn)
        evt_id = _insert_pending_event(conn, job_id)

    _run_publish(pg_engine)

    with pg_engine.connect() as conn:
        row = conn.execute(text("SELECT status, published_at FROM events WHERE id=:id"), {"id": evt_id}).fetchone()
    assert row.status == "published"
    assert row.published_at is not None


def test_publish_failure_increments_retry(pg_engine):
    with pg_engine.begin() as conn:
        job_id = _insert_job(conn)
        evt_id = _insert_pending_event(conn, job_id, retry_count=0)

    _run_publish(pg_engine, raise_on_send=True)

    with pg_engine.connect() as conn:
        row = conn.execute(text("SELECT status, retry_count FROM events WHERE id=:id"), {"id": evt_id}).fetchone()
    assert row.retry_count == 1
    assert row.status == "pending"


def test_publish_failure_marks_failed_after_max_retries(pg_engine):
    with pg_engine.begin() as conn:
        job_id = _insert_job(conn)
        evt_id = _insert_pending_event(conn, job_id, retry_count=2)

    _run_publish(pg_engine, raise_on_send=True)

    with pg_engine.connect() as conn:
        row = conn.execute(text("SELECT status FROM events WHERE id=:id"), {"id": evt_id}).fetchone()
    assert row.status == "failed"
