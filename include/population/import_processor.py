"""
Import processor — UnitOfWork pattern.

Mirrors Producer.IntegrationLayer/UnitOfWork.cs from im-practices/cloud-events
(samples/publish-using-outbox/Producer.IntegrationLayer/UnitOfWork.cs).
"""
from __future__ import annotations
import csv
import logging
import os
from datetime import datetime, timezone
from collections.abc import Mapping
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Connection

from messaging.events.population_events import PersonAdded, PersonUpdated, PersonDeleted
from messaging.events.cloudevents.converter import to_cloud_event
from population.db import import_jobs, population, crud_operations, outbox

log = logging.getLogger(__name__)

_REQUIRED_HEADERS = {
    "id", "firstName", "lastName", "zipCode", "streetAddress",
    "city", "state", "number", "gender",
}

_COL_MAP = {
    "id": "id",
    "firstName": "first_name",
    "middleName": "middle_name",
    "lastName": "last_name",
    "streetAddress": "street_address",
    "city": "city",
    "state": "state",
    "zipCode": "zip_code",
    "number": "number",
    "gender": "gender",
    "age": "age",
}

_PERSON_DATA_COLS = tuple(_COL_MAP.values())


def compute_person_key(row: dict) -> str:
    """Stable person identifier from the CSV id column."""
    person_id = (row.get("id") or "").strip()
    if not person_id:
        raise ValueError("CSV row missing id")
    return person_id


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
    mapped = {db_col: row.get(csv_col) for csv_col, db_col in _COL_MAP.items()}
    raw_age = (mapped.get("age") or "").strip()
    mapped["age"] = int(raw_age) if raw_age else None
    return mapped


def _normalize_person_value(col: str, value: Any) -> Any:
    if col == "age":
        if value is None or value == "":
            return None
        return int(value)
    if value is None:
        return ""
    return str(value).strip()


def person_record_changed(existing: Mapping[str, Any] | None, after: Mapping[str, Any]) -> bool:
    """True when any mapped person field differs from the stored row."""
    if existing is None:
        return True
    for col in _PERSON_DATA_COLS:
        before_val = _normalize_person_value(col, existing.get(col))
        after_val = _normalize_person_value(col, after.get(col))
        if before_val != after_val:
            return True
    return False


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


def diff_population(rows: list[dict], conn: Connection) -> tuple[list[dict], int]:
    """
    Compare CSV rows against current population table.
    Returns (ops, skipped) where ops is a list of dicts:
    {operation, person_key, before, after, row}, and skipped is unchanged rows.
    """
    result = conn.execute(text("SELECT * FROM population"))
    existing: dict[str, dict] = {r.person_key: dict(r._mapping) for r in result}

    ops = []
    skipped = 0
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

        after = _row_to_db(row)
        before = existing.get(key)

        if explicit_op == "add":
            if key in existing:
                if not person_record_changed(before, after):
                    skipped += 1
                    continue
                op = "update"
            else:
                op = "add"
        elif explicit_op == "update":
            if not person_record_changed(before, after):
                skipped += 1
                continue
            op = "update"
        elif key in existing:
            if not person_record_changed(before, after):
                skipped += 1
                continue
            op = "update"
        else:
            op = "add"

        ops.append(
            {
                "operation": op,
                "person_key": key,
                "before": before,
                "after": after,
                "row": dict(row),
            }
        )

    return ops, skipped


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
        ops, skipped = diff_population(rows, conn)
        if conn.in_transaction():
            conn.commit()
        counts: dict[str, int] = {"add": 0, "update": 0, "delete": 0, "skipped": skipped}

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
                    outbox.insert().values(
                        import_job_id=job_id_value,
                        cloud_event=_cloud_event_payload(ce),
                        status="pending",
                    )
                )

            total = counts["add"] + counts["update"] + counts["delete"]
            conn.execute(
                import_jobs.update()
                .where(import_jobs.c.id == job_id_value)
                .values(
                    status="done",
                    row_count=total,
                    skipped_count=skipped,
                    error=None,
                    updated_at=datetime.now(timezone.utc),
                )
            )

        log.info("Import %s complete: %s", job_id, counts)
        applied = counts["add"] + counts["update"] + counts["delete"]
        return {
            "job_id": job_id,
            "row_count": applied,
            "skipped": skipped,
            "ops_by_type": counts,
        }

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
