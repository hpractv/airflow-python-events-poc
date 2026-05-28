# Airflow Outbox EventHub POC

## 1. Overview
This repository proves a full population-import pipeline built around the outbox pattern: a CSV upload enters Postgres through Airflow, domain changes and CloudEvents are committed in one transaction, and a second DAG publishes those events to Azure Event Hubs or the local emulator. The design mirrors the contracts in `im-practices/cloud-events`, follows the ADR-33 CloudEvents style noted in the epic, and is grounded in `docs/epics/epic-001-poc-bootstrap.plan.md`.

For the two critical handoffs — **writing `outbox` rows during ingest** and **publishing `outbox` to Event Hub** — see [§3 Outbox write and publish](#3-outbox-write-and-publish).

## 2. Architecture
```mermaid
flowchart TB
  subgraph harness [POC harness :8081]
    Upload[Upload form]
    JobStatus[Job status API]
    EHSub[Event Hub subscriber]
    LiveFeed[SSE live event feed]
  end
  subgraph processing [Airflow]
    IngestDAG[file_ingest_dag]
    PublishDAG[outbox_publish_dag]
  end
  subgraph data [Data plane]
    Inbox["/data/inbox"]
    Postgres[(Postgres)]
    Emulator[Event Hubs emulator]
  end

  Upload --> Inbox
  Upload --> Postgres
  Inbox --> IngestDAG
  IngestDAG -->|txn: CRUD + outbox pending| Postgres
  Postgres --> PublishDAG
  PublishDAG -->|txn: send + mark published| Emulator
  PublishDAG -.-> AzureEH[Azure Event Hub]
  Emulator --> EHSub
  AzureEH -.-> EHSub
  EHSub --> LiveFeed
  JobStatus --> Postgres
```
See the ingest and publish transaction flows in the epic for the exact sequencing.

## 3. Outbox write and publish

Two steps matter most in this POC: **when** a row lands in `outbox`, and **how** that row reaches Event Hubs.

### When the project writes to `outbox`

Outbox rows are **not** created at CSV upload. Upload only queues work (`import_jobs.status = 'queued'`) in `ui/main.py:72-79`.

The write happens during **`file_ingest_dag`** (schedule `dags/file_ingest_dag.py:47`), which calls `process_import()` from `include/population/import_processor.py:137`:

1. Pick the oldest queued job from `import_jobs` — `dags/file_ingest_dag.py:26-31`, then call `process_import()` — `dags/file_ingest_dag.py:41` (`include/population/import_processor.py:137`).
2. Diff the CSV against `population` (add / update / delete per row) — `diff_population()` at `include/population/import_processor.py:92-134`.
3. For **each** diff operation, in **one Postgres transaction** (`with conn.begin():` at `include/population/import_processor.py:160`):
   - apply the domain change (`population`) — `include/population/import_processor.py:167-179`
   - insert an audit row (`crud_operations`) — `include/population/import_processor.py:183-191`
   - build an integration event (`PersonAdded`, `PersonUpdated`, or `PersonDeleted`) — `include/population/import_processor.py:193-203`
   - convert it to a structured CloudEvent — `to_cloud_event()` in `include/messaging/events/cloudevents/converter.py:17-39`
   - serialize for JSONB storage — `_cloud_event_payload()` at `include/population/import_processor.py:86-89`
   - **insert into `outbox`** with `status = 'pending'` — `include/population/import_processor.py:206-212` (SQLAlchemy model: `include/population/db.py:75-87`; DDL: `include/sql/001_schema.sql:44-55`)

If ingest fails, that transaction rolls back — `include/population/import_processor.py:224-234` — no partial `population` / `crud_operations` / `outbox` state.

```text
CSV upload (ui/main.py:72-79) -> import_jobs (queued)
           -> file_ingest_dag (dags/file_ingest_dag.py:17-42)
           -> BEGIN (import_processor.py:160)
                population + crud_operations + outbox (pending) (import_processor.py:167-212)
              COMMIT
```

### How `outbox` publishes to Event Hub

Publishing is a **separate** step in **`outbox_publish_dag`** (schedule `dags/outbox_publish_dag.py:122`), implemented in `_publish()` at `dags/outbox_publish_dag.py:24`:

1. `SELECT` pending rows from `outbox` (`FOR UPDATE SKIP LOCKED`, batch up to 100) — `dags/outbox_publish_dag.py:53-61` (`_BATCH_LIMIT` at `:21`).
2. Rehydrate each `cloud_event` JSON into a `CloudEvent` — `dags/outbox_publish_dag.py:77-79`.
3. Translate to Azure `EventData` (CloudEvents AMQP binary binding) — `to_azure_event_data()` in `include/messaging/eventhubs/translator.py:52-70`.
4. Send a batch with `EventHubProducerClient`:
   - **Local:** `EVENTHUB_CONNECTION_STRING` — `dags/outbox_publish_dag.py:46-48` → Event Hubs emulator namespace `emulatorNs1`, hub `poc-events` (`docker/emulator-config.json:6-9`)
   - **Azure:** `EVENTHUB_FQDN` + `EVENTHUB_NAME` + `DefaultAzureCredential` — `dags/outbox_publish_dag.py:37-44`
   - batch send — `dags/outbox_publish_dag.py:74-88`
5. In the same DB transaction (`engine.begin()` at `dags/outbox_publish_dag.py:52`):
   - on success → `UPDATE outbox SET status = 'published'` — `dags/outbox_publish_dag.py:97-105`
   - on failure → increment `retry_count`; after 3 attempts mark `failed` — `dags/outbox_publish_dag.py:107-117` (`_MAX_RETRIES` at `:20`)

The harness UI subscriber reads from the same hub/namespace and surfaces published CloudEvents on the job SSE stream — `ui/subscriber.py:42-100` (consumer), `ui/main.py:146-204` (SSE endpoint).

```text
outbox (pending) -> outbox_publish_dag (outbox_publish_dag.py:24-117)
                 -> Event Hub namespace (emulator or Azure)
                 -> outbox (published) (outbox_publish_dag.py:97-105)
                 -> UI subscriber (ui/subscriber.py:42-100) / external consumers
```

All durable POC state lives in the **`app`** database (`OUTBOX_DATABASE_URL`). Use `import_jobs`, `outbox`, `crud_operations`, and `population` to verify each stage. See [Verify jobs, outbox rows, and Event Hub events](#verify-jobs-outbox-rows-and-event-hub-events).

## 4. Prerequisites
- Docker with Compose support.
- Python packaging toolchain able to install the project locally.
- Terraform 1.5+ if you want to use `infra/terraform/`.
- `az login` for the Azure Event Hub path.
- [wtw-bdoim/cloud-events: Provides publisher and subscriber libraries for Event Hub messaging using the CloudEvents and AsyncAPI standards.](https://github.com/wtw-bdoim/cloud-events).

## 5. Quick start (local)
From the repo root:

```bash
cp .env.example .env
pip install --break-system-packages -e ".[dev]"
docker compose -f docker/docker-compose.yml up -d --build
# then browse http://localhost:8081
```

Upload `docs/fake-import-population.csv` from the harness UI. Alternative local provisioning path:

```bash
cd infra/terraform
terraform apply -var-file=envs/local.tfvars
```

Expected flow: job becomes `queued` → `processing` → `done`, then event counts move from `pending` to `published`.

## 6. Quick start (Azure Event Hub)
```bash
cp .env.example .env
cd infra/terraform
terraform apply -var-file=envs/azure.tfvars
cd /workspace
docker compose -f docker/docker-compose.yml up -d --build
```

Set `EVENTHUB_TARGET=azure`, `EVENTHUB_FQDN`, and `EVENTHUB_NAME` in `.env`. The publish DAG uses `DefaultAzureCredential`, so run `az login` first and make the same identity available to your containerized environment if needed.

## 7. Repository layout
```text
.
├── dags/                # Airflow DAGs for ingest and publish
├── include/             # PYTHONPATH code: messaging + population packages + SQL
├── ui/                  # FastAPI harness and static HTML
├── docker/              # Airflow image, compose stack, DB bootstrap, emulator config
├── infra/terraform/     # Local and Azure provisioning modules
├── data/inbox/          # Uploaded CSV landing area
├── tests/               # unit, integration, and e2e suites
└── docs/                # requirements, epic, and transfer guide
```

## 8. Configuration reference
| Variable | Purpose | Local default | Azure note |
|---|---|---|---|
| `EVENTHUB_TARGET` | Chooses `local` or `azure` code path | `local` | set to `azure` |
| `EVENTHUB_CONNECTION_STRING` | Emulator/Event Hub connection string | localhost example in `.env.example` | unused for RBAC mode |
| `EVENTHUB_NAME` | Hub name | `poc-events` | same |
| `EVENTHUB_FQDN` | Azure fully qualified namespace | empty | required for Azure |
| `OUTBOX_DATABASE_URL` | App DB for population/outbox tables | `postgresql://airflow:airflow@localhost:5432/app` | same shape |
| `INBOX_DIR` | Upload directory | `/data/inbox` | same |
| `DEFAULT_EVENT_SOURCE` | CloudEvent source | `/poc-events` | usually matches hub name |
| `DEFAULT_TYPE_PREFIX` | CloudEvent type prefix | `io.mktp/population` | same |
| `AIRFLOW__CORE__EXECUTOR` | Airflow executor | `LocalExecutor` | same |
| `AIRFLOW__CORE__LOAD_EXAMPLES` | Disable sample DAGs | `False` | same |
| `AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION` | Auto-enable DAGs | `False` | same |
| `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` | Airflow metadata DB | compose default | same |

## 9. Harness UI
The harness runs on port `8081` and exposes:
- `GET /` – upload page.
- `POST /upload` – writes a CSV to `data/inbox/{job_id}.csv` and inserts `import_jobs(status='queued')`.
- `GET /jobs/{id}` – job status plus CRUD and event counts.
- `GET /jobs/{id}/events` – raw outbox rows for that job.
- `GET /jobs/{id}/stream` – SSE live feed.

Correlation works through `import_job_id`: it is stored both on the `outbox` row and inside CloudEvent `data`, so the subscriber can filter live messages for the job being watched.

Example response from `GET /jobs/{id}`:

```json
{
  "id": "7fd4f7ae-0db2-4d64-b3e9-5e7eb0bc46f8",
  "filename": "fake-import-population.csv",
  "status": "done",
  "row_count": 10,
  "crud_counts": {"add": 10},
  "event_counts": {"published": 10}
}
```

### Verify jobs, outbox rows, and Event Hub events
Use this section when you want to confirm the local pipeline is working end-to-end.

- Source of truth database: `app` (not Airflow metadata DB).
- Local connection: `postgresql://airflow:airflow@localhost:5432/app`.
- Main verification tables:
  - `import_jobs` (job lifecycle and error state)
  - `outbox` (CloudEvents + publish status)
  - `crud_operations` (diff/audit trail)
  - `population` (materialized current state)

Quick checks in Postgres:

```bash
psql postgresql://airflow:airflow@localhost:5432/app -c "SELECT id, status, row_count, error, created_at FROM import_jobs ORDER BY created_at DESC LIMIT 20;"
psql postgresql://airflow:airflow@localhost:5432/app -c "SELECT status, count(*) FROM outbox GROUP BY status ORDER BY status;"
psql postgresql://airflow:airflow@localhost:5432/app -c "SELECT id, import_job_id, status, inserted_at, published_at FROM outbox ORDER BY inserted_at DESC LIMIT 20;"
```

Checks from the harness API (`ui/main.py`):

```bash
curl -s http://localhost:8081/jobs/<job_id> | jq          # GET /jobs/{id} — ui/main.py:84-118
curl -s http://localhost:8081/jobs/<job_id>/events | jq   # GET /jobs/{id}/events — ui/main.py:121-143
```

Checks from Event Hub emulator:

- Run `docs/read-local-event-hub-endpoint.linq` in LINQPad to inspect:
  - recent jobs (`import_jobs` query at `docs/read-local-event-hub-endpoint.linq:111-123`)
  - outbox rows (`docs/read-local-event-hub-endpoint.linq:60-73`)
  - published Event Hub events (consumer at `docs/read-local-event-hub-endpoint.linq:148-197`)

## 10. Airflow DAGs
### `file_ingest_dag` (`dags/file_ingest_dag.py`)
- Schedule: every minute — `dags/file_ingest_dag.py:47`.
- Finds the oldest queued import job — `dags/file_ingest_dag.py:26-31`.
- Loads the CSV, uses the row `id` as `person_key` — `include/population/import_processor.py:43-51` — diffs against `population` — `include/population/import_processor.py:92-134` — and writes CRUD plus outbox rows in one transaction — `include/population/import_processor.py:160-212`.
- On failure it rolls back domain/outbox work and marks the job failed — `include/population/import_processor.py:224-234`.

### `outbox_publish_dag` (`dags/outbox_publish_dag.py`)
- Schedule: every two minutes — `dags/outbox_publish_dag.py:122`.
- Selects pending rows with `FOR UPDATE SKIP LOCKED` — `dags/outbox_publish_dag.py:53-61`.
- Rehydrates structured CloudEvents and translates them to Event Hubs AMQP binary binding — `dags/outbox_publish_dag.py:77-80`, `include/messaging/eventhubs/translator.py:52-70`.
- Marks sent rows `published`; increments `retry_count` and eventually marks `failed` after three attempts — `dags/outbox_publish_dag.py:97-117`.

## 11. Database schema
The bootstrap SQL lives in `include/sql/001_schema.sql`.

| Table | Purpose | DDL |
|---|---|---|
| `import_jobs` | Upload lifecycle, path, status, error, and counts | `include/sql/001_schema.sql:6-16` |
| `population` | Current state keyed by `person_key` (CSV `id`) with `id` column | `include/sql/001_schema.sql:18-31` |
| `crud_operations` | Audit trail with `before` and `after` JSONB | `include/sql/001_schema.sql:33-41` |
| `outbox` | Durable outbox row with structured CloudEvent JSONB and publish status | `include/sql/001_schema.sql:44-55` |

SQLAlchemy Core models: `include/population/db.py:30-87`. Compose initializes the `app` database via `docker/init-db.sh:10-11`.

## 12. Event contracts
CloudEvent types:
- `io.mktp/population/person-added/1`
- `io.mktp/population/person-updated/1`
- `io.mktp/population/person-deleted/1`

Subject format: `person/{person_key}`.

Sample structured CloudEvent JSON stored in `outbox.cloud_event`:

```json
{
  "specversion": "1.0",
  "id": "1f9f19c4-e413-43b1-bdcb-4b5764a2a4c6",
  "type": "io.mktp/population/person-added/1",
  "source": "/poc-events",
  "subject": "person/abc123",
  "time": "2024-01-01T00:00:00+00:00",
  "datacontenttype": "application/json",
  "partitionkey": "person/abc123",
  "data": {
    "import_job_id": "7fd4f7ae-0db2-4d64-b3e9-5e7eb0bc46f8",
    "first_name": "Alice",
    "last_name": "Smith"
  }
}
```

## 13. Terraform
- `modules/eventhub` provisions a resource group, namespace, hub, and deployer RBAC role assignments.
- `modules/local-docker` shells out to `docker compose -f docker/docker-compose.yml up -d --build` and returns the emulator connection string.
- `envs/local.tfvars` selects emulator mode.
- `envs/azure.tfvars` selects Azure mode.

Useful commands:

```bash
cd infra/terraform
terraform apply -var-file=envs/local.tfvars
terraform apply -var-file=envs/azure.tfvars
```

## 14. Testing
```bash
make test-unit
make test-integration
make test-e2e
```

Direct equivalents:

```bash
pytest tests/unit -v
RUN_INTEGRATION_TESTS=1 pytest tests/integration -v -m integration
RUN_E2E_TESTS=1 pytest tests/e2e -v -m e2e
```

Unit tests cover event types, CloudEvent conversion, AMQP translation, and import diffing. Integration tests cover transactional ingest and publish behavior. The e2e test targets the running compose stack.

## 15. Troubleshooting
- **DAGs do not run:** verify `airflow-scheduler` is up and DAGs are unpaused.
- **Empty SSE stream:** check `event_counts` first; if rows are still `pending`, the publish DAG has not succeeded yet.
- **Azure auth failures:** RBAC assignments can take a few minutes to propagate after Terraform apply.
- **Local Event Hub issues:** the emulator is ephemeral; restart the stack and re-upload the fixture if needed.
- **Compose path errors:** run Compose from the repo root with `docker compose -f docker/docker-compose.yml up -d`.

## 16. Transfer to production
The reusable messaging pieces live under `include/messaging/`. For guidance on extracting them into another Python service, read `docs/python-messaging-port.md`. That guide explains what to copy, how to keep the outbox pattern, and where this POC intentionally stops short of the full C# library.
