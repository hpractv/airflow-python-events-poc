-- POC schema: population import with outbox pattern
-- Run once against the 'app' database

CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS import_jobs (
    id           UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    filename     TEXT        NOT NULL,
    stored_path  TEXT        NOT NULL,
    status       TEXT        NOT NULL DEFAULT 'queued'
                             CHECK (status IN ('queued', 'processing', 'done', 'failed')),
    row_count    INTEGER,
    error        TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS population (
    person_key     TEXT        PRIMARY KEY,
    first_name     TEXT,
    middle_name    TEXT,
    last_name      TEXT,
    street_address TEXT,
    city           TEXT,
    state          TEXT,
    zip_code       TEXT,
    number         TEXT,
    gender         TEXT,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS crud_operations (
    id          UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id      UUID        REFERENCES import_jobs(id),
    person_key  TEXT        NOT NULL,
    operation   TEXT        NOT NULL CHECK (operation IN ('add', 'update', 'delete')),
    before      JSONB,
    after       JSONB,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS events (
    id            UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    import_job_id UUID        REFERENCES import_jobs(id),
    cloud_event   JSONB       NOT NULL,
    status        TEXT        NOT NULL DEFAULT 'pending'
                              CHECK (status IN ('pending', 'published', 'failed')),
    inserted_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at  TIMESTAMPTZ,
    retry_count   INTEGER     NOT NULL DEFAULT 0,
    last_error    TEXT
);

CREATE INDEX IF NOT EXISTS idx_events_pending
    ON events (status, inserted_at)
    WHERE status = 'pending';

CREATE INDEX IF NOT EXISTS idx_events_import_job
    ON events (import_job_id);

CREATE INDEX IF NOT EXISTS idx_crud_ops_job
    ON crud_operations (job_id);
