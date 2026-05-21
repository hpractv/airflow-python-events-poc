"""
SQLAlchemy Core database helpers for the population / outbox schema.
"""
from __future__ import annotations
import os
from functools import lru_cache
from contextlib import contextmanager

from sqlalchemy import (
    Column, String, Text, Integer, DateTime, MetaData,
    Table, create_engine, text,
)
from sqlalchemy.dialects.postgresql import UUID, JSONB
from sqlalchemy.engine import Engine


metadata = MetaData()

import_jobs = Table(
    "import_jobs", metadata,
    Column("id", UUID(as_uuid=True), primary_key=True, server_default=text("gen_random_uuid()")),
    Column("filename", Text, nullable=False),
    Column("stored_path", Text, nullable=False),
    Column("status", String(20), nullable=False, server_default="queued"),
    Column("row_count", Integer),
    Column("error", Text),
    Column("created_at", DateTime(timezone=True), server_default=text("now()")),
    Column("updated_at", DateTime(timezone=True), server_default=text("now()")),
)

population = Table(
    "population", metadata,
    Column("person_key", Text, primary_key=True),
    Column("first_name", Text),
    Column("middle_name", Text),
    Column("last_name", Text),
    Column("street_address", Text),
    Column("city", Text),
    Column("state", Text),
    Column("zip_code", Text),
    Column("number", Text),
    Column("gender", Text),
    Column("created_at", DateTime(timezone=True), server_default=text("now()")),
    Column("updated_at", DateTime(timezone=True), server_default=text("now()")),
)

crud_operations = Table(
    "crud_operations", metadata,
    Column("id", UUID(as_uuid=True), primary_key=True, server_default=text("gen_random_uuid()")),
    Column("job_id", UUID(as_uuid=True)),
    Column("person_key", Text, nullable=False),
    Column("operation", String(20), nullable=False),
    Column("before", JSONB),
    Column("after", JSONB),
    Column("created_at", DateTime(timezone=True), server_default=text("now()")),
)

events = Table(
    "events", metadata,
    Column("id", UUID(as_uuid=True), primary_key=True, server_default=text("gen_random_uuid()")),
    Column("import_job_id", UUID(as_uuid=True)),
    Column("cloud_event", JSONB, nullable=False),
    Column("status", String(20), nullable=False, server_default="pending"),
    Column("inserted_at", DateTime(timezone=True), server_default=text("now()")),
    Column("published_at", DateTime(timezone=True)),
    Column("retry_count", Integer, nullable=False, server_default="0"),
    Column("last_error", Text),
)


@lru_cache(maxsize=1)
def get_engine() -> Engine:
    url = os.environ["OUTBOX_DATABASE_URL"]
    return create_engine(url, pool_pre_ping=True)


@contextmanager
def get_connection():
    engine = get_engine()
    with engine.connect() as conn:
        yield conn
