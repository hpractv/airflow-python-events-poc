# Airflow Outbox EventHub POC

## 1. Overview
This repository proves a full population-import pipeline built around the outbox pattern: a CSV upload enters Postgres through Airflow, domain changes and CloudEvents are committed in one transaction, and a second DAG publishes those events to Azure Event Hubs or the local emulator. The design mirrors the contracts in `im-practices/cloud-events`, follows the ADR-33 CloudEvents style noted in the epic, and is grounded in `docs/epics/epic-001-poc-bootstrap.plan.md`.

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

## 3. Prerequisites
- Docker with Compose support.
- Python packaging toolchain able to install the project locally.
- Terraform 1.5+ if you want to use `infra/terraform/`.
- `az login` for the Azure Event Hub path.
- Optional local reference clone: `/home/roy28095/github/im-practices/cloud-events`.

## 4. Quick start (local)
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

## 5. Quick start (Azure Event Hub)
```bash
cp .env.example .env
cd infra/terraform
terraform apply -var-file=envs/azure.tfvars
cd /workspace
docker compose -f docker/docker-compose.yml up -d --build
```

Set `EVENTHUB_TARGET=azure`, `EVENTHUB_FQDN`, and `EVENTHUB_NAME` in `.env`. The publish DAG uses `DefaultAzureCredential`, so run `az login` first and make the same identity available to your containerized environment if needed.

## 6. Repository layout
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

## 7. Configuration reference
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

## 8. Harness UI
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

## 9. Airflow DAGs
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

## 10. Database schema
The bootstrap SQL lives in `include/sql/001_schema.sql`.

| Table | Purpose |
|---|---|
| `import_jobs` | Upload lifecycle, path, status, error, and counts |
| `population` | Current state keyed by `person_key` |
| `crud_operations` | Audit trail with `before` and `after` JSONB |
| `events` | Durable outbox row with structured CloudEvent JSONB and publish status |

Compose initializes the `app` database automatically via `docker/init-db.sh`.

## 11. Event contracts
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

## 12. Terraform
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

## 13. Testing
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

## 14. Troubleshooting
- **DAGs do not run:** verify `airflow-scheduler` is up and DAGs are unpaused.
- **Empty SSE stream:** check `event_counts` first; if rows are still `pending`, the publish DAG has not succeeded yet.
- **Azure auth failures:** RBAC assignments can take a few minutes to propagate after Terraform apply.
- **Local Event Hub issues:** the emulator is ephemeral; restart the stack and re-upload the fixture if needed.
- **Compose path errors:** run Compose from the repo root with `docker compose -f docker/docker-compose.yml up -d`.

## 15. Transfer to production
The reusable messaging pieces live under `include/messaging/`. For guidance on extracting them into another Python service, read `docs/python-messaging-port.md`. That guide explains what to copy, how to keep the outbox pattern, and where this POC intentionally stops short of the full C# library.
