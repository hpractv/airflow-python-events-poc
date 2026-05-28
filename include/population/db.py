"""
SQLAlchemy Core database helpers for the population / outbox schema.
"""
from __future__ import annotations
import os
from contextlib import contextmanager
from functools import lru_cache

import sqlalchemy

from sqlalchemy import (
    CheckConstraint,
    Column,
    DateTime,
    ForeignKey,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    create_engine,
    text,
)
from sqlalchemy.dialects.postgresql import UUID, JSONB
from sqlalchemy.engine import Engine


metadata = MetaData()

import_jobs = Table(
    "import_jobs",
    metadata,
    Column("id", UUID(as_uuid=True), primary_key=True, server_default=text("gen_random_uuid()")),
    Column("filename", Text, nullable=False),
    Column("stored_path", Text, nullable=False),
    Column("status", String(20), nullable=False, server_default=text("'queued'")),
    Column("row_count", Integer),
    Column("skipped_count", Integer),
    Column("error", Text),
    Column("created_at", DateTime(timezone=True), server_default=text("now()")),
    Column("updated_at", DateTime(timezone=True), server_default=text("now()")),
    CheckConstraint("status IN ('queued', 'processing', 'done', 'failed')", name="import_jobs_status_check"),
)

population = Table(
    "population",
    metadata,
    Column("person_key", Text, primary_key=True),
    Column("id", Text, nullable=False),
    Column("first_name", Text),
    Column("middle_name", Text),
    Column("last_name", Text),
    Column("street_address", Text),
    Column("city", Text),
    Column("state", Text),
    Column("zip_code", Text),
    Column("number", Text),
    Column("gender", Text),
    Column("age", Integer),
    Column("created_at", DateTime(timezone=True), server_default=text("now()")),
    Column("updated_at", DateTime(timezone=True), server_default=text("now()")),
)

crud_operations = Table(
    "crud_operations",
    metadata,
    Column("id", UUID(as_uuid=True), primary_key=True, server_default=text("gen_random_uuid()")),
    Column("job_id", UUID(as_uuid=True), ForeignKey("import_jobs.id"), nullable=False),
    Column("person_key", Text, nullable=False),
    Column("operation", String(20), nullable=False),
    Column("before", JSONB),
    Column("after", JSONB),
    Column("created_at", DateTime(timezone=True), server_default=text("now()")),
    CheckConstraint("operation IN ('add', 'update', 'delete')", name="crud_operations_operation_check"),
)

outbox = Table(
    "outbox",
    metadata,
    Column("id", UUID(as_uuid=True), primary_key=True, server_default=text("gen_random_uuid()")),
    Column("import_job_id", UUID(as_uuid=True), ForeignKey("import_jobs.id"), nullable=False),
    Column("cloud_event", JSONB, nullable=False),
    Column("status", String(20), nullable=False, server_default=text("'pending'")),
    Column("inserted_at", DateTime(timezone=True), server_default=text("now()")),
    Column("published_at", DateTime(timezone=True)),
    Column("retry_count", Integer, nullable=False, server_default=text("0")),
    Column("last_error", Text),
    CheckConstraint("status IN ('pending', 'published', 'failed')", name="outbox_status_check"),
)


@lru_cache(maxsize=1)
def get_engine() -> Engine:
    url = os.environ["OUTBOX_DATABASE_URL"]
    # Airflow 2.9 image ships SQLAlchemy 1.4; local/dev uses 2.x.
    kwargs: dict = {"pool_pre_ping": True}
    if sqlalchemy.__version__.startswith("1."):
        kwargs["future"] = True
    return create_engine(url, **kwargs)


@contextmanager
def get_connection():
    engine = get_engine()
    with engine.connect() as conn:
        yield conn
