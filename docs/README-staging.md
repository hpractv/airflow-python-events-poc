# Airflow Outbox EventHub POC

Prove a population-import pipeline with the outbox pattern: CSV upload → Postgres + CloudEvents in one transaction → Airflow publish to Event Hubs (emulator or Azure). Design follows `docs/epics/epic-001-poc-bootstrap.plan.md` and ADR-33 CloudEvents style.

## Run the POC

**Prerequisites:** Docker with Compose. Optional: Python 3.11+ if you run tests locally.

From the **repository root**:

```bash
# 1. Environment (defaults work for local emulator)
cp .env.example .env

# 2. Start the stack (Postgres, Airflow, Event Hubs emulator, UI)
docker compose -f docker/docker-compose.yml up -d --build

# 3. Wait until services are healthy (first boot may take a few minutes)
docker compose -f docker/docker-compose.yml ps
```

**Use the harness:**

| Step | Action |
|------|--------|
| Open UI | [http://localhost:8081](http://localhost:8081) |
| Upload | `docs/fake-import-population.csv` (or any valid CSV) |
| Airflow (optional) | [http://localhost:8080](http://localhost:8080) — login `admin` / `admin` |
| Watch progress | Job status on the UI; ingest runs every minute, publish every two minutes |

**Expected result:** job `queued` → `processing` → `done`, then event counts move from `pending` to `published`. Live events appear on the job SSE stream when the emulator subscriber is connected.

**Stop the stack:**

```bash
docker compose -f docker/docker-compose.yml down
# or: make down
```

**Makefile shortcuts:** `make up`, `make down`, `make build` — see [docker/README.md](docker/README.md).

**Azure Event Hub path:** provision with Terraform, set `EVENTHUB_TARGET=azure` and related vars in `.env`, then start the same compose stack. Details in [Quick start (Azure)](#quick-start-azure) below.

## Documentation

| Document | Description |
|----------|-------------|
| [docker/README.md](docker/README.md) | Compose stacks, Dockerfiles, emulator config — what each file is for (local run vs Ralph agent) |
| [tests/README.md](tests/README.md) | Unit, integration, and E2E tests — prerequisites, markers, compose vs local harness |
| [docs/requirements.md](docs/requirements.md) | Functional requirements for the POC |
| [docs/epics/epic-001-poc-bootstrap.plan.md](docs/epics/epic-001-poc-bootstrap.plan.md) | Epic plan, task breakdown, architecture notes |
| [docs/python-messaging-port.md](docs/python-messaging-port.md) | Extracting `include/messaging/` into another Python service |
| [.env.example](.env.example) | All environment variables (compose, Airflow, Event Hub, Ralph agent) |

## Overview

This repository proves a full population-import pipeline built around the outbox pattern: a CSV upload enters Postgres through Airflow, domain changes and CloudEvents are committed in one transaction, and a second DAG publishes those events to Azure Event Hubs or the local emulator. The design mirrors the contracts in `im-practices/cloud-events` where applicable.

## Architecture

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

See the ingest and publish transaction flows in the epic for exact sequencing.

## Prerequisites

- Docker with Compose support (required for the default POC run).
- Python 3.11+ and `pip install -e ".[dev]"` for [tests](tests/README.md).
- Terraform 1.5+ for [infra/terraform](infra/terraform/) provisioning.
- `az login` for the Azure Event Hub path.
- Optional local reference clone: `im-practices/cloud-events`.

## Quick start (Azure)

```bash
cp .env.example .env
cd infra/terraform
terraform apply -var-file=envs/azure.tfvars
cd ../..   # repo root
docker compose -f docker/docker-compose.yml up -d --build
```

Set `EVENTHUB_TARGET=azure`, `EVENTHUB_FQDN`, and `EVENTHUB_NAME` in `.env`. The publish DAG uses `DefaultAzureCredential` — run `az login` and ensure the same identity is available to containers if needed.

## Repository layout

```text
.
├── dags/                # Airflow DAGs for ingest and publish
├── include/             # PYTHONPATH: messaging + population + SQL
├── ui/                  # FastAPI harness and static HTML
├── docker/              # Compose, images, emulator — see docker/README.md
├── infra/terraform/     # Local and Azure provisioning
├── data/inbox/          # Uploaded CSV landing area
├── tests/               # unit, integration, e2e — see tests/README.md
└── docs/                # requirements, epic, messaging port guide
```

## Configuration reference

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

Full list: [.env.example](.env.example).

## Harness UI

The harness runs on port `8081` and exposes:

- `GET /` – upload page.
- `POST /upload` – writes a CSV to `data/inbox/{job_id}.csv` and inserts `import_jobs(status='queued')`.
- `GET /jobs/{id}` – job status plus CRUD and event counts.
- `GET /jobs/{id}/events` – raw outbox rows for that job.
- `GET /jobs/{id}/stream` – SSE live feed.

Correlation works through `import_job_id`: it is stored both on the `events` row and inside CloudEvent `data`, so the subscriber can filter live messages for the job being watched.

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

## Airflow DAGs

### `file_ingest_dag`

- Schedule: every minute.
- Finds the oldest queued import job.
- Loads the CSV, computes `person_key = sha256(normalize(firstName|lastName|zipCode|streetAddress))`, diffs against `population`, and writes CRUD plus outbox rows in one transaction.
- On failure it rolls back domain/outbox work and marks the job failed.

### `outbox_publish_dag`

- Schedule: every two minutes.
- Selects pending rows with `FOR UPDATE SKIP LOCKED`.
- Rehydrates structured CloudEvents and translates them to Event Hubs AMQP binary binding.
- Marks sent rows `published`; increments `retry_count` and eventually marks `failed` after three attempts.

## Database schema

The bootstrap SQL lives in `include/sql/001_schema.sql`.

| Table | Purpose |
|---|---|
| `import_jobs` | Upload lifecycle, path, status, error, and counts |
| `population` | Current state keyed by `person_key` |
| `crud_operations` | Audit trail with `before` and `after` JSONB |
| `events` | Durable outbox row with structured CloudEvent JSONB and publish status |

Compose initializes the `app` database via [docker/init-db.sh](docker/init-db.sh).

## Event contracts

CloudEvent types:

- `io.mktp/population/person-added/1`
- `io.mktp/population/person-updated/1`
- `io.mktp/population/person-deleted/1`

Subject format: `person/{person_key}`.

Sample structured CloudEvent JSON stored in `events.cloud_event`:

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

## Terraform

- `modules/eventhub` provisions a resource group, namespace, hub, and deployer RBAC role assignments.
- `modules/local-docker` shells out to `docker compose -f docker/docker-compose.yml up -d --build` and returns the emulator connection string.
- `envs/local.tfvars` selects emulator mode.
- `envs/azure.tfvars` selects Azure mode.

```bash
cd infra/terraform
terraform apply -var-file=envs/local.tfvars
terraform apply -var-file=envs/azure.tfvars
```

Alternative to manual compose for local stack: `terraform apply -var-file=envs/local.tfvars`.

## Testing

Quick commands (details in [tests/README.md](tests/README.md)):

```bash
make test-unit
make test-integration    # needs Postgres — see tests README
make test-e2e            # needs compose stack up
make test-e2e-local      # Postgres only, no Docker stack
```

Direct equivalents:

```bash
pytest tests/unit -v
RUN_INTEGRATION_TESTS=1 pytest tests/integration -v -m integration
RUN_E2E_TESTS=1 pytest tests/e2e -v -m e2e
```

## Troubleshooting

- **Stack won't start:** see [docker/README.md](docker/README.md) — rebuild `eventhub-emulator`, check compose paths from repo root.
- **DAGs do not run:** verify `airflow-scheduler` is up and DAGs are unpaused.
- **Empty SSE stream:** check `event_counts` first; if rows are still `pending`, the publish DAG has not succeeded yet.
- **Azure auth failures:** RBAC assignments can take a few minutes to propagate after Terraform apply.
- **Local Event Hub issues:** the emulator is ephemeral; restart the stack and re-upload the fixture if needed.
- **Compose path errors:** run from repo root: `docker compose -f docker/docker-compose.yml up -d`.

## Transfer to production

Reusable messaging code lives under `include/messaging/`. For extraction into another Python service, read [docs/python-messaging-port.md](docs/python-messaging-port.md).
