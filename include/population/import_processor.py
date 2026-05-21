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
from collections.abc import Mapping
from typing import Any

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


def _json_safe(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, Mapping):
        return {key: _json_safe(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_json_safe(item) for item in value]
    if isinstance(value, tuple):
        return [_json_safe(item) for item in value]
    return value


def _cloud_event_payload(event) -> dict[str, Any]:
    payload = {key: _json_safe(value) for key, value in event.get_attributes().items()}
    payload["data"] = _json_safe(event.data)
    return payload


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
            ops.append(
                {
                    "operation": "delete",
                    "person_key": key,
                    "before": existing.get(key),
                    "after": None,
                    "row": dict(row),
                }
            )
            continue

        if explicit_op in {"add", "update"}:
            op = explicit_op
        elif key in existing:
            op = "update"
        else:
            op = "add"

        ops.append(
            {
                "operation": op,
                "person_key": key,
                "before": existing.get(key),
                "after": _row_to_db(row),
                "row": dict(row),
            }
        )

    return ops


def process_import(job_id: str, csv_path: str, conn: Connection) -> dict:
    """
    Transactional import: load CSV, diff, apply CRUD + outbox in one transaction.
    Mirrors UnitOfWork.StoreEventsToOutbox pattern.
    """
    source = os.environ.get("DEFAULT_EVENT_SOURCE", "/poc-events")
    job_id_value = str(job_id)
    now = datetime.now(timezone.utc)

    conn.execute(
        import_jobs.update()
        .where(import_jobs.c.id == job_id_value)
        .values(status="processing", error=None, updated_at=now)
    )
    conn.commit()

    try:
        rows = load_csv(csv_path)
        ops = diff_population(rows, conn)
        if conn.in_transaction():
            conn.commit()
        counts: dict[str, int] = {"add": 0, "update": 0, "delete": 0}

        with conn.begin():
            for op in ops:
                operation = op["operation"]
                key = op["person_key"]
                before = _json_safe(op["before"]) if op["before"] is not None else None
                after = _json_safe(op["after"]) if op["after"] is not None else None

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

                conn.execute(
                    crud_operations.insert().values(
                        job_id=job_id_value,
                        person_key=key,
                        operation=operation,
                        before=before,
                        after=after,
                    )
                )

                if operation == "add":
                    evt = PersonAdded(person_key=key, import_job_id=job_id_value, after=after or {})
                elif operation == "update":
                    evt = PersonUpdated(
                        person_key=key,
                        import_job_id=job_id_value,
                        before=before or {},
                        after=after or {},
                    )
                else:
                    evt = PersonDeleted(person_key=key, import_job_id=job_id_value, before=before or {})

                ce = to_cloud_event(evt, source=source)
                conn.execute(
                    events.insert().values(
                        import_job_id=job_id_value,
                        cloud_event=_cloud_event_payload(ce),
                        status="pending",
                    )
                )

            total = counts["add"] + counts["update"] + counts["delete"]
            conn.execute(
                import_jobs.update()
                .where(import_jobs.c.id == job_id_value)
                .values(status="done", row_count=total, error=None, updated_at=datetime.now(timezone.utc))
            )

        log.info("Import %s complete: %s", job_id, counts)
        return {"job_id": job_id, "row_count": sum(counts.values()), "ops_by_type": counts}

    except Exception as exc:
        log.exception("Import %s failed: %s", job_id, exc)
        if conn.in_transaction():
            conn.rollback()
        with conn.begin():
            conn.execute(
                import_jobs.update()
                .where(import_jobs.c.id == job_id_value)
                .values(status="failed", error=str(exc), updated_at=datetime.now(timezone.utc))
            )
        raise
