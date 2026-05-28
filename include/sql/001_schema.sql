-- POC schema: population import with outbox pattern
-- Run once against the 'app' database

CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS import_jobs (
    id           UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    filename     TEXT        NOT NULL,
    stored_path  TEXT        NOT NULL,
    status       TEXT        NOT NULL DEFAULT 'queued'
                             CHECK (status IN ('queued', 'processing', 'done', 'failed')),
    row_count      INTEGER,
    skipped_count  INTEGER,
    error          TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS population (
    person_key     TEXT        PRIMARY KEY,
    id             TEXT        NOT NULL,
    first_name     TEXT,
    middle_name    TEXT,
    last_name      TEXT,
    street_address TEXT,
    city           TEXT,
    state          TEXT,
    zip_code       TEXT,
    number         TEXT,
    gender         TEXT,
    age            INTEGER,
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

CREATE TABLE IF NOT EXISTS outbox (
    id            UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    import_job_id UUID        REFERENCES import_jobs(id),
    cloud_event   JSONB       NOT NULL,
    status        TEXT        NOT NULL DEFAULT 'pending'
                              CONSTRAINT outbox_status_check
                              CHECK (status IN ('pending', 'published', 'failed')),
    inserted_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at  TIMESTAMPTZ,
    retry_count   INTEGER     NOT NULL DEFAULT 0,
    last_error    TEXT
);

CREATE INDEX IF NOT EXISTS idx_outbox_pending
    ON outbox (status, inserted_at)
    WHERE status = 'pending';

CREATE INDEX IF NOT EXISTS idx_outbox_import_job
    ON outbox (import_job_id);

CREATE INDEX IF NOT EXISTS idx_crud_ops_job
    ON crud_operations (job_id);

-- Idempotent upgrades for databases created before these columns were added
ALTER TABLE population ADD COLUMN IF NOT EXISTS age INTEGER;
ALTER TABLE import_jobs ADD COLUMN IF NOT EXISTS skipped_count INTEGER;
ALTER TABLE population ADD COLUMN IF NOT EXISTS id TEXT;
UPDATE population SET id = person_key WHERE id IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_population_id ON population (id);
