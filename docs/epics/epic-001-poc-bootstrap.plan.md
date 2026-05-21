---
name: Airflow Outbox EventHub POC
epic: epic-001
title: POC Bootstrap
overview: "POC harness: upload UI with live Event Hub subscriber; ingest DAG (diff → transactional CRUD + outbox); publish DAG (transactional forward + status); unit/integration tests; im-practices/cloud-events patterns in Python."
todos:
  - id: scaffold
    content: Repo layout, .gitignore, .env.example, detailed README.md, docs/requirements.md
    status: pending
  - id: python-port-doc
    content: Write docs/python-messaging-port.md — transfer guide for Python cloud-events patterns
    status: pending
  - id: test-ui
    content: POC harness UI — upload, job status, Event Hub subscriber (SSE), filter events by import_job_id
    status: pending
  - id: outbox-lib
    content: SQL schema, integration events (person-added/updated/deleted), cloudevents + Event Hub translator, import processor
    status: pending
  - id: docker-stack
    content: Dockerfile + compose (Postgres, Airflow, upload UI, Event Hubs emulator, init SQL, inbox volume)
    status: pending
  - id: dags
    content: file_ingest_dag (CRUD + CloudEvent outbox) and outbox_publish_dag (ICloudEventForwarder-style); fake-import CSV
    status: pending
  - id: terraform-azure
    content: Terraform modules/eventhub (RG, namespace, hub, RBAC role assignments for deployer principal)
    status: pending
  - id: terraform-local
    content: Terraform modules/local-docker (build image, emulator, compose up) + env tfvars
    status: pending
  - id: unit-tests
    content: pytest unit tests — diff/CRUD, IntegrationEvent, to_cloud_event, Event Hub translator
    status: pending
  - id: integration-tests
    content: pytest integration tests — Postgres transactions, ingest + publish DAGs, optional compose profile
    status: pending
  - id: e2e-harness
    content: E2E test — upload via UI API, assert DB + subscriber receives CloudEvents for job
    status: pending
---

# Epic 001: Airflow + Outbox + Event Hub POC (Bootstrap)

Canonical plan for this POC. Refine this file in place; do not rely on Cursor plan artifacts for updates.

# Airflow + Outbox + Event Hub POC

## Alignment with [im-practices/cloud-events](https://github.com/im-practices/cloud-events)

Python port of the same contracts used in **ADR-33** (CloudEvents + AsyncAPI).

**Local reference clone (canonical for this POC):**

| Environment | Path |
|-------------|------|
| WSL / Linux | `/home/roy28095/github/im-practices/cloud-events` |
| Windows (via WSL) | `\\WSL$\Ubuntu\home\roy28095\github\im-practices\cloud-events` |

Key paths inside that repo:

- Outbox sample: `samples/publish-using-outbox/` (`Producer.IntegrationLayer/UnitOfWork.cs`, `Producer.EventHubPublisher/EventPublisherService.cs`)
- CloudEvent mapping: `src/Mktp.Messaging.Events.Publisher.CloudEvents/IntegrationEventExtensions.cs`
- Event Hub binding: `src/Mktp.Messaging.EventHubs.Publisher.CloudEvents/CloudEventTranslator.cs`
- Contracts: `src/Mktp.Messaging.Events/IIntegrationEvent.cs`, `EventType.cs`, `EventSubject.cs`

### C# concept → Python POC mapping

| C# (cloud-events) | Python POC |
|-------------------|------------|
| `IIntegrationEvent` | `IntegrationEvent` protocol in `include/messaging/events/integration_event.py` |
| `EventType` / `[EventTypeName("hold-requested", 1)]` | `EventType` struct + event classes with `event_type_name` (past-tense kebab-case + version) |
| `EventSubject` (`cardholder/1234`) | `EventSubject(subject_type, subject_id)` → `person/{person_key}` |
| `IntegrationEventExtensions.ToCloudEvent()` | `to_cloud_event(integration_event)` using [`cloudevents`](https://pypi.org/project/cloudevents/) SDK |
| `StandardMktpExtensions` (partition key, tracing) | Set `partitionkey` extension = CloudEvent `subject`; optional `traceparent` on ingest |
| `UnitOfWork.StoreEventsToOutbox` | Ingest DAG: **same transaction** as `population` + `crud_operations` → insert structured CloudEvent JSON |
| `dbo.Events ([Event] NVARCHAR)` | Table `events` column `cloud_event` (JSON text, structured mode) + `inserted_at` |
| `EventPublisherService` + `ICloudEventForwarder` | `outbox_publish_dag` rehydrates CloudEvent → `CloudEventTranslator.to_azure_event_data()` → Event Hub |
| `CloudEventTranslator.ToAzureEventData` | AMQP **binary binding**: body = payload JSON; properties `cloudEvents:*` per [spec](https://github.com/cloudevents/spec/blob/v1.0.1/amqp-protocol-binding.md) |
| `IntegrationEventTypeRegistry` | `IntegrationEventRegistry` with `default_event_source`, `default_type_prefix` for population bounded context |

### Population integration events (past-tense names)

Prefix: `io.mktp/population` (configurable). Source: `/poc-events` (matches Event Hub name per ADR-33) (should match Event Hub name / ADR convention).

| CRUD op | Event type (`type` attribute) | Subject | Payload |
|---------|------------------------------|---------|---------|
| add | `io.mktp/population/person-added/1` | `person/{person_key}` | Full person row after insert |
| update | `io.mktp/population/person-updated/1` | `person/{person_key}` | `{ "before": {...}, "after": {...} }` |
| delete | `io.mktp/population/person-deleted/1` | `person/{person_key}` | `before` snapshot |

Each event: new UUID `id`, `time` = UTC now, `datacontenttype` = `application/json`, `data` includes domain payload plus `import_job_id` for harness filtering.

### Outbox schema (CloudEvents + per-row publish status)

| Table | Columns | Notes |
|-------|---------|-------|
| `events` | `id`, `import_job_id`, `cloud_event` (JSONB), `status` (`pending`/`published`/`failed`), `inserted_at`, `published_at`, `retry_count`, `last_error` | Structured CloudEvent JSON at ingest; publisher updates row on success/failure |
| `population`, `import_jobs`, `crud_operations` | (see data model) | Domain + audit |

`import_job_id` on `events` and in CloudEvent `data` enables the UI subscriber to filter events for a given upload.

Publisher selects `status='pending'` with `FOR UPDATE SKIP LOCKED` (batch limit 100). C# sample's timestamp checkpoint is **not** used — explicit per-row status matches the publish DAG flow below.

### Publish path (Python)

```python
# Ingest — after diff/plan (outside txn), then:
with transaction():
    apply_population_crud(...)
    insert crud_operations
    for op in ops:
        ce = to_cloud_event(...)
        INSERT events (import_job_id, cloud_event, status='pending', ...)
    update import_jobs status='done'
    commit()

# Publish DAG:
with transaction():
    rows = SELECT ... FROM events WHERE status='pending' FOR UPDATE SKIP LOCKED LIMIT 100
    send Event Hub batch
    on success: UPDATE events SET status='published', published_at=now()
    on failure: UPDATE events SET retry_count++, status='failed' or pending
    commit()
```

Dependencies: `cloudevents`, `azure-eventhub`, `azure-identity` (Azure RBAC path unchanged).

### Repository layout additions

```
include/messaging/
├── events/
│   ├── integration_event.py      # Protocol mirroring IIntegrationEvent
│   ├── event_type.py             # EventType prefix + version formatting
│   ├── event_subject.py
│   ├── population_events.py      # PersonAdded, PersonUpdated, PersonDeleted
│   └── registry.py               # IntegrationEventRegistry
├── events/cloudevents/
│   ├── extensions.py             # partitionkey, tracing helpers
│   └── converter.py              # to_cloud_event()
└── eventhubs/
    └── translator.py             # CloudEvent → EventData (binary binding)
```

### Out of scope for POC (present in full library)

- AsyncAPI generator (`Mktp.Messaging.Events.Publisher.AsyncApi`)
- Subscriber pipeline / Function App triggers
- Legacy `Mktp.Messaging.EventHub` message formats


## Answer: local Event Hub

Yes. Microsoft ships an **Azure Event Hubs emulator** as a Docker container (AMQP/Kafka, connection-string style, dev-only). It does not persist data across restarts and is not a substitute for production Event Hubs, but it fits this POC well.

**Two targets, one codebase:**

| Target | Event Hub endpoint | How you provision |
|--------|-------------------|-------------------|
| **Local (default)** | Emulator in Docker | [Event Hubs emulator installer](https://github.com/Azure/azure-event-hubs-emulator-installer) via compose + Terraform `docker` resources |
| **Azure** | Real namespace/hub | Terraform `azurerm` module + RBAC for deployer; `DefaultAzureCredential` in publish DAG |

Switch via env / tfvars (`eventhub_target = local | azure`), not separate DAG code paths.

---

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

### Domain: population import

Reference dataset: [`docs/fake-import-population.csv`](../fake-import-population.csv) (~1000 rows). Columns:

`firstName`, `middleName`, `lastName`, `streetAddress`, `city`, `state`, `zipCode`, `number`, `gender`

**Natural key** (stable person identity for upsert/delete):

`person_key = sha256(normalize(firstName|lastName|zipCode|streetAddress))` — middleName/number/gender can change on update.

**Import file format (POC):**

| Column | Required | Notes |
|--------|----------|-------|
| All population columns | Yes | Same headers as reference CSV |
| `operation` | No | `add` (default), `update`, or `delete`. Reference file omits column → treat every row as **add** on first run; re-upload same keys with `operation=update` or `delete` for demos |

### Data model

| Table | Purpose |
|-------|---------|
| `import_jobs` | One row per UI upload: `id`, `filename`, `stored_path`, `status` (`queued`→`processing`→`done`/`failed`), `row_count`, `error`, timestamps |
| `population` | Current person records: `person_key` PK + CSV columns + `created_at`, `updated_at` |
| `crud_operations` | Audit of each applied change: `id`, `job_id`, `person_key`, `operation` (`add`/`update`/`delete`), `before` JSONB, `after` JSONB, `created_at` |
| `events` | Outbox row per integration event: `import_job_id`, `cloud_event`, `status`, timestamps, retry metadata |

See **DAG transaction flows** below for ingest and publish behavior.

---

## Repository layout (greenfield)

Current repo has [`.gitignore`](../../.gitignore), [`docs/fake-import-population.csv`](../fake-import-population.csv), [`docs/requirements.md`](../requirements.md) (summary), plus implementation docs below. Proposed structure:

```
airflow-python-events-poc/
├── docker/
│   ├── Dockerfile                 # extends apache/airflow, adds azure-eventhub + app deps
│   └── docker-compose.yml         # postgres, airflow (web+scheduler), emulator, volumes
├── dags/
│   ├── file_ingest_dag.py
│   └── outbox_publish_dag.py
├── include/                       # on PYTHONPATH (Airflow 2 convention)
│   ├── population/
│   │   ├── db.py                  # SQLAlchemy + import_jobs / population / crud_operations
│   │   └── import_processor.py    # CSV → CRUD + CloudEvent outbox (UnitOfWork pattern)
│   └── messaging/                 # Python port of im-practices/cloud-events (see plan section)
│   └── sql/
│       ├── 001_schema.sql         # population, import_jobs, crud_operations, events (with status)
│       └── 002_seed.sql           # optional empty
├── ui/
│   ├── Dockerfile
│   ├── main.py                    # FastAPI routes
│   ├── subscriber.py              # Event Hub consumer → job filter → SSE bridge
│   └── static/index.html          # harness: upload + live event log
├── data/inbox/                    # UI writes uploads here
├── docs/
│   ├── fake-import-population.csv   # reference import (~1000 rows)
│   ├── python-messaging-port.md     # Python patterns for transfer to other projects
│   ├── requirements.md
│   └── epics/
│       └── epic-001-poc-bootstrap.plan.md
├── infra/terraform/
│   ├── main.tf
│   ├── variables.tf
│   ├── outputs.tf                 # namespace FQDN, hub name (no secrets)
│   ├── providers.tf               # azurerm + docker (+ optional compose)
│   ├── modules/
│   │   ├── eventhub/              # namespace, hub, role assignments for deployer
│   │   └── local-docker/          # docker_image build + emulator + compose up
│   └── envs/
│       ├── local.tfvars
│       └── azure.tfvars
├── .env.example
├── README.md                      # detailed implementation & operations guide
├── tests/
│   ├── unit/
│   ├── integration/
│   └── e2e/
├── pyproject.toml

```

---

## Docker / Airflow stack

**Executor:** `LocalExecutor` (simplest single-node POC; no Redis/Celery).

**Services in [`docker/docker-compose.yml`](../../docker/docker-compose.yml):**

1. **Postgres** — Airflow metadata DB *and* app DB (`outbox` schema on same instance, separate database or schema `app`).
2. **Airflow** — official image extended in [`docker/Dockerfile`](../../docker/Dockerfile):
   - `apache-airflow-providers-postgres`
   - `cloudevents`, `azure-eventhub`, `azure-identity`
   - `sqlalchemy`, `psycopg2-binary`
3. **Event Hubs emulator** — sidecar from Microsoft installer repo (config JSON defines hub name `poc-events`, 2 partitions).
4. **Upload UI** — lightweight FastAPI container, port **8081**, shared `data/inbox` volume and Postgres `app` DB
5. **Volumes** — `./dags`, `./include`, `./ui`, `./data/inbox`, `./logs`

**Init:** one-shot runs `001_schema.sql` before scheduler/UI start.

**Airflow config (env):**

- `AIRFLOW__CORE__LOAD_EXAMPLES=False`
- `AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=False` (optional, for faster POC demos)
- Variables via `.env` / compose:
  - **Local emulator:** `EVENTHUB_CONNECTION_STRING`, `EVENTHUB_NAME`
  - **Azure:** `EVENTHUB_TARGET=azure`, `EVENTHUB_FQDN` (e.g. `myns.servicebus.windows.net`), `EVENTHUB_NAME`
  - **Shared:** `OUTBOX_DATABASE_URL`, `INBOX_DIR=/data/inbox`
  - **Azure from Docker:** mount `~/.azure` (or set `AZURE_*` SP env vars) so `DefaultAzureCredential` works inside the Airflow container


---

## POC harness UI (upload + live subscriber)

Single **FastAPI** service on port **8081** — the interactive harness for the POC (no auth).

### Upload and job tracking

| Endpoint | Behavior |
|----------|----------|
| `GET /` | Harness page: upload form, job status panel, live event log |
| `POST /upload` | Save `.csv` to `data/inbox/{job_id}.csv`, insert `import_jobs` (`queued`) |
| `GET /jobs/{id}` | Job status + counts: population rows touched, `crud_operations`, `events` by status |
| `GET /jobs/{id}/events` | DB view of outbox rows for this job (pending / published / failed) |

Ingest DAG polls `import_jobs` (e.g. every 1 min) or optional Airflow REST trigger on upload.

### Event Hub subscriber (live feed)

Background **EventHubConsumerClient** in the UI process (consumer group `$Default` or `poc-harness`):

- Starts with the UI container; connects to emulator (local) or Azure (RBAC via `DefaultAzureCredential` / connection string).
- Deserializes incoming messages using the same CloudEvent binary binding as the publisher (mirror `CloudEventTranslator` / subscriber patterns from `/home/roy28095/github/im-practices/cloud-events`).
- Filters events where `data.import_job_id` (or agreed extension) matches the job the user is watching.
- Pushes matching events to browsers via **Server-Sent Events (SSE)** `GET /jobs/{id}/stream`.

Harness page flow: user uploads file → watches job move `queued` → `processing` → `done` → sees CloudEvents appear in the live feed as `outbox_publish_dag` publishes them.

This replaces a standalone `scripts/consume_test.py` for manual demos; keep a thin CLI consumer optional for CI only.

---

## DAG transaction flows

### 1. `file_ingest_dag` — file processing

```mermaid
sequenceDiagram
  participant UI as Harness upload
  participant DAG as file_ingest_dag
  participant DB as Postgres

  UI->>DB: import_jobs queued
  DAG->>DAG: Load CSV, diff vs population
  Note over DAG: Compute add/update/delete plan in memory
  DAG->>DB: BEGIN TRANSACTION
  DAG->>DB: Apply population CRUD
  DAG->>DB: Insert crud_operations
  DAG->>DB: Insert events outbox pending CloudEvents
  DAG->>DB: import_jobs done, COMMIT
```

| Phase | In transaction? | Actions |
|-------|-----------------|--------|
| **Prepare** | No | Read CSV; validate headers; for each row compute `person_key` and `operation` (column or diff vs `population`); build list of planned add/update/delete |
| **Commit** | **Yes** | `BEGIN` → apply `population` changes → insert `crud_operations` → for each op build integration event → `to_cloud_event()` → `INSERT events` (`status=pending`, `import_job_id`) → update `import_jobs` (`done` / `failed`) → `COMMIT` |

On any error: `ROLLBACK`, set `import_jobs.status=failed` and `error` (separate short transaction if needed).

**First-time demo:** upload [`fake-import-population.csv`](../fake-import-population.csv) → ~1000 adds + ~1000 pending outbox rows.

### 2. `outbox_publish_dag` — event publishing

```mermaid
sequenceDiagram
  participant DAG as outbox_publish_dag
  participant DB as Postgres
  participant EH as Event Hub

  DAG->>DB: BEGIN TRANSACTION
  DAG->>DB: SELECT pending events FOR UPDATE SKIP LOCKED
  DAG->>EH: Send batch EventData
  alt send OK
    DAG->>DB: UPDATE events status published
  else send fail
    DAG->>DB: UPDATE retry_count, status failed or pending
  end
  DAG->>DB: COMMIT
```

| Step | Actions |
|------|--------|
| 1 | `BEGIN TRANSACTION` |
| 2 | Pick up `events` where `status='pending'` (`FOR UPDATE SKIP LOCKED`, limit 100) |
| 3 | Deserialize `cloud_event` → `cloud_event_translator.to_azure_event_data()` → send via `EventHubProducerClient` |
| 4 | **On success:** `UPDATE events SET status='published', published_at=now()` for sent ids |
| 5 | **On failure:** increment `retry_count`, set `last_error`; mark `failed` after N retries (else leave `pending`) |
| 6 | `COMMIT` |

- **Schedule:** every 1–2 minutes (`*/2 * * * *`).
- **Partition key:** CloudEvent `subject` (per cloud-events library).
- **Idempotency:** CloudEvent `id` as `MessageId`.

Harness UI subscriber receives events **after** step 3 once they are on the hub (validates full pipeline).

---

## Terraform

### Azure module (`modules/eventhub`)

Resources (typical POC sizing):

- `azurerm_resource_group`
- `azurerm_eventhub_namespace` (Basic tier for cost)
- `azurerm_eventhub` (e.g. `poc-events`)
- **No shared access key / connection string** for the Azure path (RBAC only)

**RBAC — deployer principal** (user or SP running `terraform apply`):

```hcl
data "azurerm_client_config" "current" {}

resource "azurerm_role_assignment" "deployer_data_sender" {
  scope                = azurerm_eventhub_namespace.poc.id
  role_definition_name = "Azure Event Hubs Data Sender"
  principal_id         = data.azurerm_client_config.current.object_id
}

resource "azurerm_role_assignment" "deployer_data_receiver" {
  scope                = azurerm_eventhub_namespace.poc.id
  role_definition_name = "Azure Event Hubs Data Receiver"
  principal_id         = data.azurerm_client_config.current.object_id
}
```

Assign at **namespace** scope so the deployer can send to any hub in the POC namespace (including `poc-events`). Optional: narrow scope to `azurerm_eventhub.poc_events.id` for least privilege.

**Outputs (non-sensitive):** `eventhub_namespace_fqdn`, `eventhub_name`, `resource_group_name`

Requires: deployer signed in via `az login` (or SP env vars) with permission to create role assignments; `subscription_id`, `location` variables.

### Local Docker module (`modules/local-docker`)

Uses **`hashicorp/docker`** provider:

1. **`docker_image`** — build [`docker/Dockerfile`](../../docker/Dockerfile) tag `airflow-poc:local`
2. **Emulator container** — pull/run `mcr.microsoft.com/azure-messaging-eventhubs-emulator` (or installer compose service) with published AMQP port and mounted `Config.json` matching hub name `poc-events`
3. **Compose orchestration** — recommended approach for Airflow multi-service:
   - Either **`kreuzwerker/docker-compose`** provider pointing at [`docker/docker-compose.yml`](../../docker/docker-compose.yml)
   - Or `terraform_data` + `local-exec` `docker compose up -d` (simpler, slightly less pure IaC)

**Outputs for local:** emulator connection string (from emulator docs / config), `OUTBOX_DATABASE_URL`, compose service URLs.

### Root wiring

- `eventhub_target = "local"` → apply `local-docker` module only (no Azure cost)
- `eventhub_target = "azure"` → apply `eventhub` module; set `EVENTHUB_FQDN` / `EVENTHUB_NAME` in `.env`; deployer uses same identity for `az login` / `DefaultAzureCredential`

`.env.example` documents both modes.

---

## Configuration flow

### Local (emulator)

```mermaid
sequenceDiagram
  participant TF as Terraform
  participant Env as dotenv
  participant DAG as outbox_publish_dag

  TF->>Env: emulator connection_string
  Env->>DAG: EVENTHUB_CONNECTION_STRING
  DAG->>DAG: EventHubProducerClient conn string
```

### Azure (RBAC)

```mermaid
sequenceDiagram
  participant User as Deployer az login
  participant TF as Terraform
  participant RBAC as Azure RBAC
  participant DAG as outbox_publish_dag
  participant EH as Event Hub

  User->>TF: terraform apply
  TF->>RBAC: Data Sender on namespace for deployer object_id
  User->>DAG: DefaultAzureCredential same principal
  DAG->>EH: EventHubProducerClient FQDN plus credential
```

After `terraform apply -var-file=envs/azure.tfvars`:

```bash
az login   # same principal that ran apply
cd infra/terraform
terraform output -json >> ../../.env   # FQDN, hub name, EVENTHUB_TARGET=azure
docker compose -f docker/docker-compose.yml up -d
# compose mounts ~/.azure for AzureCliCredential inside Airflow (POC dev path)
```

(User runs from README; exact commands in implementation.)

---

## Auth (dual mode)

| Target | Auth | Notes |
|--------|------|-------|
| **Local emulator** | Connection string | Emulator does not support Entra ID / RBAC; use emulator config connection string in `.env` |
| **Azure** | **RBAC** | No SAS policy in Terraform; `azurerm_client_config` deployer gets **Azure Event Hubs Data Sender** (and **Data Receiver** for smoke-test consumer) on the POC namespace |

Publish DAG branches on `EVENTHUB_TARGET`. Never commit secrets; add `*.env`, `terraform.tfstate*` to [`.gitignore`](../../.gitignore).

**POC limitation:** Airflow-in-Docker → Azure uses the deployer's credential via mounted `~/.azure` or SP env vars—not workload managed identity (out of scope).

**Event source:** set `DEFAULT_EVENT_SOURCE=/poc-events` to match Event Hub name per ADR-33.

---


---

## Documentation deliverables

Two markdown artifacts are **required at implementation completion** (not optional stubs).

### 1. [README.md](../../README.md) — implementation & operations guide

Audience: developers running, extending, or operating the POC. Should be detailed enough to onboard without reading the epic plan.

**Required sections (table of contents):**

| # | Section | Content |
|---|---------|---------|
| 1 | Overview | What the POC proves; link to epic plan and ADR-33 / cloud-events |
| 2 | Architecture | Mermaid diagram (harness + Airflow + Postgres + Event Hub); link to transaction flows |
| 3 | Prerequisites | Docker/WSL2, Python 3.11+, Terraform, `az login` (Azure path), local cloud-events clone path |
| 4 | Quick start (local) | `cp .env.example .env` → `terraform apply` (local) OR `docker compose up` → open harness `http://localhost:8081` → upload sample CSV |
| 5 | Quick start (Azure Event Hub) | `terraform apply -var-file=envs/azure.tfvars`, RBAC notes, mount `~/.azure` |
| 6 | Repository layout | Annotated tree of `dags/`, `include/`, `ui/`, `infra/`, `tests/` |
| 7 | Configuration reference | Every env var: `EVENTHUB_*`, `OUTBOX_DATABASE_URL`, `DEFAULT_EVENT_SOURCE`, `DEFAULT_TYPE_PREFIX`, etc. |
| 8 | Harness UI | Upload flow, job status API, SSE event stream, how `import_job_id` correlation works |
| 9 | Airflow DAGs | `file_ingest_dag` and `outbox_publish_dag` schedules, triggers, transaction semantics, failure behavior |
| 10 | Database schema | Tables, ER-style summary, migration/init (`001_schema.sql`) |
| 11 | Event contracts | `person-added` / `person-updated` / `person-deleted` types, subject format, sample CloudEvent JSON |
| 12 | Terraform | Modules, `local` vs `azure` tfvars, outputs, RBAC roles assigned to deployer |
| 13 | Testing | `make test-unit` / `test-integration` / `test-e2e`; markers; CI-friendly compose profile |
| 14 | Troubleshooting | RBAC propagation delay, emulator ephemeral data, Airflow DAG not running, empty SSE stream |
| 15 | Transfer to production | Pointer to `docs/python-messaging-port.md` for lifting Python libraries into another repo |

Include copy-paste commands, expected outputs, and screenshots or ASCII examples where helpful (e.g. sample `GET /jobs/{id}` JSON).

### 2. [docs/python-messaging-port.md](../python-messaging-port.md) — Python transfer guide

Audience: engineers porting this POC’s **Python messaging layer** into a more established project (may not use Airflow). Focus on reusable code, not Docker/Terraform/harness specifics.

**Required sections:**

| # | Section | Content |
|---|---------|---------|
| 1 | Purpose | What to copy vs what stays POC-only (see table below) |
| 2 | C# → Python mapping | Full table: each type in `im-practices/cloud-events` and its Python module (mirror epic alignment section, expanded) |
| 3 | Package structure | `include/messaging/` layout; recommendation to publish as internal package `your_org.messaging` |
| 4 | `IntegrationEvent` protocol | Methods, why they exist, example `PersonAdded` dataclass |
| 5 | `EventType` and `EventSubject` | Naming rules (past-tense kebab-case, prefix `io.mktp/.../1`), validation rules ported from C# |
| 6 | `to_cloud_event()` | Structured mode JSON; extensions (`partitionkey`, `traceparent`); `datacontenttype` |
| 7 | Outbox pattern | When to serialize to DB; column shape; **ingest transaction** pseudocode; alignment with `UnitOfWork.cs` |
| 8 | `cloud_event_translator` | AMQP binary binding to Azure `EventData`; property list; link to `CloudEventTranslator.cs` line references |
| 9 | Publishing loop | **Publish transaction** pseudocode; `FOR UPDATE SKIP LOCKED`; status transitions; retry policy |
| 10 | Subscribing | How harness `subscriber.py` decodes messages; same decoder for production consumers |
| 11 | Configuration | `DEFAULT_EVENT_SOURCE`, type prefix, credential modes (connection string vs RBAC) |
| 12 | Integration checklist | Step-by-step for adopting in an existing Python service (SQLAlchemy session, background worker vs Airflow DAG) |
| 13 | Testing when porting | Which unit tests to copy; contract tests for CloudEvent shape; compatibility with C# publishers/subscribers |
| 14 | Known gaps vs C# library | AsyncAPI generator, subscriber pipeline middleware, legacy message formats |

**Copy vs POC-only:**

| Reuse in target project | Leave in POC repo |
|------------------------|-------------------|
| `include/messaging/**` | `dags/`, Airflow config |
| Outbox SQL pattern + status columns | Harness UI (unless you want a dev tool) |
| `population/import_processor.py` as **example** domain logic | Terraform modules |
| Translator + converter tests | `fake-import-population.csv` (replace with your domain) |

Cross-link README ↔ python-messaging-port ↔ local cloud-events paths (`/home/roy28095/github/im-practices/cloud-events`).


---

## Testing strategy

### Unit tests (`tests/unit/`)

Fast, no Docker. Run with `pytest tests/unit`.

| Area | Examples |
|------|----------|
| Import diff | CSV row → `person_key`; detect add vs update vs delete; optional `operation` column |
| `EventType` / `EventSubject` | Format validation mirrors C# rules |
| `to_cloud_event()` | Required attributes, `datacontenttype`, `data.import_job_id`, partition key extension |
| `cloud_event_translator` | Binary binding properties, `MessageId`, payload JSON |
| Publish state machine | pending → published / failed logic |

### Integration tests (`tests/integration/`)

Require Postgres (and optionally Event Hubs emulator). Use **pytest** + **testcontainers** (`postgres`) or `docker compose --profile test`.

| Test | Validates |
|------|-----------|
| Ingest transaction | Rollback leaves no partial `population` / `events`; commit writes aligned CRUD + outbox |
| Publish transaction | Pending rows marked `published` only after mock/send success; failed send does not commit published status |
| CloudEvent round-trip | Stored JSON → translator → matches expected Event Hub properties |

Mark with `@pytest.mark.integration`; skip if `RUN_INTEGRATION_TESTS` unset.

### E2E harness test (`tests/e2e/`)

Against running compose stack:

1. `POST /upload` with small fixture CSV (10 rows).
2. Wait for `import_jobs.status=done` (poll `GET /jobs/{id}`).
3. Wait for `events` all `published` (or timeout).
4. Assert SSE/stream received N CloudEvents with matching `import_job_id` and expected `type` values.

Optional CI job: `docker compose up -d` → `pytest tests/e2e` → teardown.

### Tooling

- `pyproject.toml` / `requirements-dev.txt`: `pytest`, `pytest-asyncio`, `httpx`, `testcontainers[postgres]`
- `Makefile` or README targets: `test-unit`, `test-integration`, `test-e2e`

## Implementation order

1. **Scaffold** — folders, `.gitignore`, `.env.example`, populate `docs/requirements.md` from epic
2. **SQL + messaging libs** — schema, `include/messaging/*` (IntegrationEvent, CloudEvent converter, Event Hub translator), population import processor
3. **Docker** — Dockerfile, compose (Postgres + Airflow + emulator), init SQL
4. **DAGs** — ingest + publish, sample CSV
5. **Terraform** — eventhub module, local-docker module, root outputs
6. **POC harness UI** — upload, job status, Event Hub subscriber + SSE
7. **Unit tests** — messaging + import + translator
8. **Integration tests** — transactional ingest/publish against Postgres
9. **E2E test** — full harness path with compose
10. **README.md** — full implementation guide (all sections above)
11. **docs/python-messaging-port.md** — Python transfer write-up for adoption in established projects

---

## Out of scope (keeps POC small)

- Celery/Kubernetes executor
- Workload managed identity for Airflow containers (deployer RBAC via `az login` is in scope)
- Exactly-once delivery guarantees beyond idempotency keys
- Debezium / CDC; separate message broker
- Full AsyncAPI codegen in CI (unit/integration/e2e tests are **in scope**)

---

## Risks / notes

- **Emulator data is ephemeral** — restarts clear events; acceptable for POC.
- **Airflow + Terraform Docker** — multi-container Airflow is usually compose-driven; Terraform owns **image build + emulator + apply compose**, not re-implementing every Airflow service in raw `docker_container` resources.
- **WSL2** — ensure Docker Desktop/WSL integration is on (your environment is WSL2).
- **RBAC propagation** — role assignments can take 1–5 minutes; retry publish DAG if auth fails immediately after apply.
