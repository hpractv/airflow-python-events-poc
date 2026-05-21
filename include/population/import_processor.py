"""
Import processor — UnitOfWork pattern.

Mirrors Producer.IntegrationLayer/UnitOfWork.cs from im-practices/cloud-events
(samples/publish-using-outbox/Producer.IntegrationLayer/UnitOfWork.cs).
"""
from __future__ import annotations
import csv
import hashlib
import logging
import os
from datetime import datetime, timezone

from sqlalchemy import text
from sqlalchemy.engine import Connection

from messaging.events.population_events import PersonAdded, PersonUpdated, PersonDeleted
from messaging.events.cloudevents.converter import to_cloud_event
from population.db import import_jobs, population, crud_operations, events

log = logging.getLogger(__name__)

_REQUIRED_HEADERS = {
    "firstName", "lastName", "zipCode", "streetAddress",
    "city", "state", "number", "gender",
}

_COL_MAP = {
    "firstName": "first_name",
    "middleName": "middle_name",
    "lastName": "last_name",
    "streetAddress": "street_address",
    "city": "city",
    "state": "state",
    "zipCode": "zip_code",
    "number": "number",
    "gender": "gender",
}


def compute_person_key(row: dict) -> str:
    """sha256 of normalised firstName|lastName|zipCode|streetAddress."""
    parts = "|".join([
        (row.get("firstName", "") or "").strip().lower(),
        (row.get("lastName", "") or "").strip().lower(),
        (row.get("zipCode", "") or "").strip().lower(),
        (row.get("streetAddress", "") or "").strip().lower(),
    ])
    return hashlib.sha256(parts.encode("utf-8")).hexdigest()


def load_csv(path: str) -> list[dict]:
    with open(path, newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        fieldnames = set(reader.fieldnames or [])
        missing = _REQUIRED_HEADERS - fieldnames
        if missing:
            raise ValueError(f"CSV missing required columns: {sorted(missing)}")
        rows = list(reader)
    return rows


def _row_to_db(row: dict) -> dict:
    """Map CSV column names to DB column names."""
    return {db_col: row.get(csv_col) for csv_col, db_col in _COL_MAP.items()}


def diff_population(rows: list[dict], conn: Connection) -> list[dict]:
    """
    Compare CSV rows against current population table.
    Returns list of dicts: {operation, person_key, before, after, row}
    """
    result = conn.execute(text("SELECT * FROM population"))
    existing: dict[str, dict] = {r.person_key: dict(r._mapping) for r in result}

    ops = []
    for row in rows:
        key = compute_person_key(row)
        explicit_op = (row.get("operation") or "").strip().lower() or None

        if explicit_op == "delete":
            if key in existing:
                ops.append({"operation": "delete", "person_key": key, "before": existing[key], "after": None, "row": row})
            continue

        if key in existing:
            op = explicit_op or "update"
            ops.append({"operation": op, "person_key": key, "before": existing[key], "after": _row_to_db(row), "row": row})
        else:
            op = explicit_op or "add"
            ops.append({"operation": op, "person_key": key, "before": None, "after": _row_to_db(row), "row": row})

    return ops


def process_import(job_id: str, csv_path: str, conn: Connection) -> dict:
    """
    Transactional import: load CSV, diff, apply CRUD + outbox in one transaction.
    Mirrors UnitOfWork.StoreEventsToOutbox pattern.
    """
    source = os.environ.get("DEFAULT_EVENT_SOURCE", "/poc-events")

    conn.execute(
        import_jobs.update()
        .where(import_jobs.c.id == job_id)
        .values(status="processing", updated_at=datetime.now(timezone.utc))
    )
    conn.commit()

    try:
        rows = load_csv(csv_path)
        ops = diff_population(rows, conn)
        counts: dict[str, int] = {"add": 0, "update": 0, "delete": 0}

        with conn.begin():
            for op in ops:
                operation = op["operation"]
                key = op["person_key"]
                before = op["before"]
                after = op["after"]

                if operation == "add":
                    conn.execute(population.insert().values(person_key=key, **after))
                    counts["add"] += 1
                elif operation == "update":
                    conn.execute(
                        population.update()
                        .where(population.c.person_key == key)
                        .values(updated_at=datetime.now(timezone.utc), **after)
                    )
                    counts["update"] += 1
                elif operation == "delete":
                    conn.execute(population.delete().where(population.c.person_key == key))
                    counts["delete"] += 1
                else:
                    raise ValueError(f"Unsupported operation: {operation}")

                conn.execute(crud_operations.insert().values(
                    job_id=job_id,
                    person_key=key,
                    operation=operation,
                    before=before,
                    after=after,
                ))

                if operation == "add":
                    evt = PersonAdded(person_key=key, import_job_id=job_id, after=after)
                elif operation == "update":
                    evt = PersonUpdated(person_key=key, import_job_id=job_id, before=before, after=after)
                else:
                    evt = PersonDeleted(person_key=key, import_job_id=job_id, before=before)

                ce = to_cloud_event(evt, source=source)
                ce_dict = {
                    "specversion": ce["specversion"],
                    "id": ce["id"],
                    "type": ce["type"],
                    "source": ce["source"],
                    "subject": ce["subject"],
                    "time": ce["time"],
                    "datacontenttype": ce["datacontenttype"],
                    "partitionkey": ce.get("partitionkey"),
                    "data": ce.data,
                }

                conn.execute(events.insert().values(
                    import_job_id=job_id,
                    cloud_event=ce_dict,
                    status="pending",
                ))

            total = counts["add"] + counts["update"] + counts["delete"]
            conn.execute(
                import_jobs.update()
                .where(import_jobs.c.id == job_id)
                .values(status="done", row_count=total, updated_at=datetime.now(timezone.utc))
            )

        log.info("Import %s complete: %s", job_id, counts)
        return {"job_id": job_id, "row_count": sum(counts.values()), "ops_by_type": counts}

    except Exception as exc:
        log.exception("Import %s failed: %s", job_id, exc)
        try:
            conn.rollback()
            conn.execute(
                import_jobs.update()
                .where(import_jobs.c.id == job_id)
                .values(status="failed", error=str(exc), updated_at=datetime.now(timezone.utc))
            )
            conn.commit()
        except Exception:
            pass
        raise
