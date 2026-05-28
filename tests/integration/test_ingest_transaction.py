import pytest
from sqlalchemy import text

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def set_db_url(pg_engine, monkeypatch):
    monkeypatch.setenv("OUTBOX_DATABASE_URL", str(pg_engine.url))
    monkeypatch.setenv("DEFAULT_EVENT_SOURCE", "/poc-events")
    import population.db as db_module
    db_module.get_engine.cache_clear()
    monkeypatch.setattr(db_module, "get_engine", lambda: pg_engine)
    yield
    with pg_engine.begin() as conn:
        conn.execute(text("DELETE FROM outbox"))
        conn.execute(text("DELETE FROM crud_operations"))
        conn.execute(text("DELETE FROM population"))
        conn.execute(text("DELETE FROM import_jobs"))


def _write_test_csv(tmp_path, rows, extra_cols=None):
    import csv
    fieldnames = ["id", "firstName", "lastName", "zipCode", "streetAddress",
                  "city", "state", "number", "gender", "middleName", "age"]
    if extra_cols:
        fieldnames += extra_cols
    path = tmp_path / "integration_import.csv"
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow(row)
    return str(path)


def _make_rows(n=3):
    return [
        {
            "id": f"test-person-{i:04d}",
            "firstName": f"First{i}", "lastName": f"Last{i}",
            "zipCode": f"{10000+i}", "streetAddress": f"{i} Main St",
            "city": "Anytown", "state": "CA", "number": str(i), "gender": "M", "middleName": "", "age": str(20 + i),
        }
        for i in range(n)
    ]


@pytest.fixture
def job_id(pg_engine):
    with pg_engine.begin() as conn:
        result = conn.execute(
            text("INSERT INTO import_jobs (filename, stored_path) VALUES ('test.csv', 'data/inbox/test.csv') RETURNING id")
        )
        return str(result.fetchone()[0])


def test_commit_adds_rows(pg_engine, job_id, tmp_path):
    from population.import_processor import process_import
    csv_path = _write_test_csv(tmp_path, _make_rows(3))
    with pg_engine.connect() as conn:
        result = process_import(job_id, csv_path, conn)
    assert result["row_count"] == 3
    with pg_engine.connect() as conn:
        pop_count = conn.execute(text("SELECT count(*) FROM population")).scalar()
        crud_count = conn.execute(text("SELECT count(*) FROM crud_operations")).scalar()
        evt_count = conn.execute(text("SELECT count(*) FROM outbox WHERE status='pending'")) .scalar()
        event = conn.execute(text("SELECT cloud_event FROM outbox LIMIT 1")).fetchone()[0]
        job = conn.execute(text("SELECT status FROM import_jobs WHERE id=:id"), {"id": job_id}).fetchone()
        ages = conn.execute(text("SELECT age FROM population ORDER BY age")).scalars().all()
        ids = conn.execute(text("SELECT id FROM population ORDER BY id")).scalars().all()
    assert pop_count == 3
    assert ages == [20, 21, 22]
    assert ids == ["test-person-0000", "test-person-0001", "test-person-0002"]
    assert crud_count == 3
    assert evt_count == 3
    assert isinstance(event["time"], str)
    assert event["partitionkey"] == event["subject"]
    assert event["data"]["import_job_id"] == job_id
    assert job.status == "done"


def test_import_job_id_on_events(pg_engine, job_id, tmp_path):
    from population.import_processor import process_import
    csv_path = _write_test_csv(tmp_path, _make_rows(2))
    with pg_engine.connect() as conn:
        process_import(job_id, csv_path, conn)
    with pg_engine.connect() as conn:
        rows = conn.execute(
            text("SELECT import_job_id::text FROM outbox WHERE import_job_id=:jid"),
            {"jid": job_id}
        ).fetchall()
    assert len(rows) == 2
    assert all(r[0] == job_id for r in rows)


def test_reimport_unchanged_rows_skips_updates(pg_engine, job_id, tmp_path):
    from population.import_processor import process_import

    csv_path = _write_test_csv(tmp_path, _make_rows(2))
    with pg_engine.connect() as conn:
        process_import(job_id, csv_path, conn)
    with pg_engine.connect() as conn:
        second = process_import(job_id, csv_path, conn)

    with pg_engine.connect() as conn:
        pop_count = conn.execute(text("SELECT count(*) FROM population")).scalar()
        crud_count = conn.execute(text("SELECT count(*) FROM crud_operations")).scalar()
        outbox_count = conn.execute(text("SELECT count(*) FROM outbox")).scalar()
        job = conn.execute(
            text("SELECT row_count, skipped_count FROM import_jobs WHERE id=:id"),
            {"id": job_id},
        ).fetchone()

    assert pop_count == 2
    assert crud_count == 2
    assert outbox_count == 2
    assert second["row_count"] == 0
    assert second["skipped"] == 2
    assert job.row_count == 0
    assert job.skipped_count == 2


def test_rollback_on_outbox_failure(pg_engine, job_id, tmp_path, monkeypatch):
    import population.import_processor as importer
    from population.import_processor import process_import

    real_to_cloud_event = importer.to_cloud_event
    call_count = {"value": 0}

    def flaky_to_cloud_event(event, source=None):
        call_count["value"] += 1
        if call_count["value"] == 2:
            raise RuntimeError("simulated outbox failure")
        return real_to_cloud_event(event, source=source)

    monkeypatch.setattr(importer, "to_cloud_event", flaky_to_cloud_event)

    csv_path = _write_test_csv(tmp_path, _make_rows(2))

    with pg_engine.connect() as conn:
        with pytest.raises(RuntimeError, match="simulated outbox failure"):
            process_import(job_id, csv_path, conn)

    with pg_engine.connect() as conn:
        pop_count = conn.execute(text("SELECT count(*) FROM population")).scalar()
        crud_count = conn.execute(text("SELECT count(*) FROM crud_operations")).scalar()
        evt_count = conn.execute(text("SELECT count(*) FROM outbox")).scalar()
        job = conn.execute(
            text("SELECT status, error FROM import_jobs WHERE id=:id"),
            {"id": job_id},
        ).fetchone()

    assert pop_count == 0
    assert crud_count == 0
    assert evt_count == 0
    assert job.status == "failed"
    assert "simulated outbox failure" in job.error
