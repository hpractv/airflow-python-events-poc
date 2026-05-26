# Tests

This directory holds the POC test suite: fast unit tests, Postgres-backed integration tests, and end-to-end harness tests. All suites use **pytest**; markers and skip rules live in each folder’s `conftest.py` and in `pyproject.toml`.

## Layout

```
tests/
├── conftest.py              # Adds include/ to sys.path for all suites
├── fixtures/
│   └── small_import.csv     # Sample CSV for manual or future fixture use
├── unit/                    # No external services
├── integration/             # Real Postgres (testcontainers or local cluster)
└── e2e/
    ├── test_harness.py      # Full Docker Compose stack (emulator + Airflow + UI)
    └── test_harness_local.py # Same pipeline without Docker (inline DAG simulation)
```

## Prerequisites

Install dev dependencies from the repo root:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

`tests/conftest.py` prepends `include/` to `PYTHONPATH`, so imports use `messaging.*` and `population.*` without an editable install, but installing the project is recommended.

### Pytest cache warnings

If you see `PytestCacheWarning: Permission denied` on `.pytest_cache`, the directory was likely created by root (e.g. a Docker agent). Fix once:

```bash
rm -rf .pytest_cache
# or: sudo chown -R "$(id -u)":"$(id -g)" .pytest_cache
```

## Quick reference

| Suite | Makefile | Command |
|-------|----------|---------|
| Unit | `make test-unit` | `pytest tests/unit -v` |
| Integration | `make test-integration` | `RUN_INTEGRATION_TESTS=1 pytest tests/integration -v -m integration` |
| E2E (compose) | `make test-e2e` | `RUN_E2E_TESTS=1 pytest tests/e2e -v -m e2e` |
| E2E (local) | `make test-e2e-local` | `RUN_E2E_TESTS=1 pytest tests/e2e/test_harness_local.py -v -m e2e_local` |

Integration and E2E tests are **skipped by default** unless `RUN_INTEGRATION_TESTS=1` or `RUN_E2E_TESTS=1` is set.

---

## Unit tests (`tests/unit/`)

Fast, isolated checks for messaging contracts, CloudEvent conversion, Event Hub translation, and import logic. No Docker or database required.

| File | What it covers |
|------|----------------|
| `test_event_type.py` | `EventType` validation (kebab-case, past tense, version) |
| `test_event_subject.py` | `EventSubject` string form and immutability |
| `test_population_events.py` | `PersonAdded` / `PersonUpdated` / `PersonDeleted`, `IntegrationEvent` protocol |
| `test_registry.py` | `IntegrationEventRegistry` defaults and env overrides |
| `test_converter.py` | `to_cloud_event()` attributes, partition key, env source |
| `test_translator.py` | AMQP binary binding, `cloudEvents:*` properties, round-trip |
| `test_import_processor.py` | `compute_person_key`, CSV load/validation, `diff_population` |

**Run:** `pytest tests/unit -v` (44 tests)

---

## Integration tests (`tests/integration/`)

Transactional behavior against a **real Postgres** database with schema from `include/sql/001_schema.sql`.

| File | What it covers |
|------|----------------|
| `test_ingest_transaction.py` | `process_import` commit, `import_job_id` on events, rollback on failure |
| `test_publish_transaction.py` | Outbox publish: `published`, retry count, `failed` after max retries (mocked Event Hub send) |

**Postgres sources** (see `integration/conftest.py`):

1. **`OUTBOX_DATABASE_URL`** — preferred for local dev (e.g. `pg_ctlcluster` Unix socket).
2. **testcontainers** — `PostgresContainer("postgres:16")` when the URL is unset and Docker can start containers.

**Run:**

```bash
# Local Postgres example (after creating DB + applying schema)
export OUTBOX_DATABASE_URL="postgresql+psycopg2://root@/test_integration?host=/var/run/postgresql"
RUN_INTEGRATION_TESTS=1 pytest tests/integration -v -m integration
```

Event Hub is **not** required; publish tests mock the send path.

---

## End-to-end tests (`tests/e2e/`)

Two harnesses validate the same business outcome (upload → ingest → publish → SSE) at different infrastructure levels.

### Compose-stack E2E (`test_harness.py`, marker `e2e`)

Exercises the **full** stack:

- UI (`POST /upload`, `GET /jobs/{id}`, SSE `GET /jobs/{id}/stream`)
- Airflow `file_ingest_dag` and `outbox_publish_dag`
- Event Hubs emulator + Azurite
- Postgres outbox

**Flow:** upload a 10-row CSV → wait for `import_jobs.status=done` and `crud_counts.add == 10` → wait for 10 `published` events → collect ≥10 SSE CloudEvents for the job.

**Prerequisites:**

1. Stack up and healthy:

   ```bash
   docker compose -f docker/docker-compose.yml up -d --build
   ```

   Services: `postgres`, `airflow-webserver`, `airflow-scheduler`, `eventhub-emulator`, `ui` (UI on host port **8081**).

2. Run tests from the **host** or from a **Ralph Docker agent** (see below):

   ```bash
   RUN_E2E_TESTS=1 pytest tests/e2e/test_harness.py -v -m e2e
   # default UI_BASE_URL=http://localhost:8081
   UI_BASE_URL=http://localhost:8081 RUN_E2E_TESTS=1 pytest tests/e2e -v -m e2e
   ```

### Running compose E2E from a Ralph Docker agent

The agent does not run a nested Docker daemon. It mounts the **host** `docker.sock` and invokes `docker compose -f docker/docker-compose.yml`, so application stack containers are created on the host—the same ones you would get from running compose locally.

**Ralph settings** (persist in `ralph/settings.json`; an empty `dockerComposeFile` falls back to the bundled ralph-gui image, which breaks this flow):

| Setting | Value |
|---------|--------|
| Compose file | `docker/docker-compose.agents.yml` |
| Service name | `ralph-agent` |
| Allow agents to run Docker | on |
| Run agents in Docker | on |

**Repo `.env`** (repo root, gitignored): `COPILOT_GITHUB_TOKEN` for the loop; E2E defaults in `docker-compose.agents.yml` set `RUN_E2E_TESTS=1` and `UI_BASE_URL=http://host.docker.internal:8081`. See [`.env.example`](../.env.example) and [docker/README.md](../docker/README.md#ralph-agent).

**Recreate the agent** after changing `.env` or `Dockerfile.ralph-agent`:

```bash
RALPH_REPO_ROOT="$(pwd)" docker compose -f docker/docker-compose.agents.yml up -d --build --force-recreate ralph-agent
```

In Ralph, **Set Docker** should pass in-container `docker info` and `docker compose version`.

**Inside the agent** (compose E2E / task 13):

```bash
docker compose -f docker/docker-compose.yml up -d --build
# wait for postgres, airflow-*, eventhub-emulator, ui healthy
RUN_E2E_TESTS=1 pytest tests/e2e -v -m e2e
```

Use `UI_BASE_URL=http://host.docker.internal:8081` when pytest runs inside the agent (UI port **8081** is published on the host). On the host, `http://localhost:8081` is fine.

**Host prerequisite:** the host daemon must be able to create containers (`docker run --rm alpine true` succeeds). Some WSL/kernel setups fail with `operation not permitted` on mount namespaces; in that case run compose E2E on the host or in CI, not via nested compose from the agent.

### Why compose E2E was hard to automate in agents

Several independent misconfigurations each looked like “Docker does not work in the agent”:

1. **Wrong agent compose file** — Ralph’s bundled `ralph-gui/docker-compose.agents.yml` defaults `INSTALL_DOCKER_CLI=false` and does not mount `docker.sock`. This repo’s `docker/docker-compose.agents.yml` must be set explicitly.
2. **Stale agent image** — In-container `docker info` requires an image built with `INSTALL_DOCKER_CLI=true` (`Dockerfile.ralph-agent` default). Rebuild after changing build args; use **Set Docker** to validate.
3. **`.env` tokens not reaching the container** — Putting `COPILOT_GITHUB_TOKEN=${COPILOT_GITHUB_TOKEN:-}` under compose `environment:` overrides `env_file` with an empty value when Ralph’s process does not export the token. Auth vars must come from `env_file: ../.env` only (see comments in `docker-compose.agents.yml`).
4. **UI URL from inside the agent** — `localhost:8081` inside the container is not the UI service; use `host.docker.internal:8081` (`extra_hosts` + default `UI_BASE_URL`).
5. **Two compose projects** — Agent stack (`docker-compose.agents.yml`) vs application stack (`docker-compose.yml`). E2E needs both: a healthy `ralph-agent` and a separately started application stack.
6. **Timing and health** — Emulator healthcheck, DAG unpause, and harness timeouts (60s job / 120s publish); failures are often stack health or timing, not pytest logic.

The checklist above is what made task 13 reproducible for later Ralph loops and for anyone recreating this setup.

### Local E2E (`test_harness_local.py`, marker `e2e_local`)

Same pipeline **without** Docker Compose:

- Session fixture starts the FastAPI UI via uvicorn (port **18081**).
- `_run_ingest_once()` / `_run_publish_once()` mirror the Airflow DAGs in-process.
- Event Hub subscriber may fail to connect (no emulator); HTTP and DB paths still run.

| Test | Purpose |
|------|---------|
| `test_upload_ingest_publish_pipeline` | Full upload → done → published counts |
| `test_job_events_endpoint_returns_outbox_rows` | `GET /jobs/{id}/events` |
| `test_upload_returns_404_for_unknown_job` | Negative path |

**Run:**

```bash
export OUTBOX_DATABASE_URL="postgresql+psycopg2://root@/test_e2e?host=/var/run/postgresql"
# Apply include/sql/001_schema.sql to that database first
RUN_E2E_TESTS=1 pytest tests/e2e/test_harness_local.py -v -m e2e_local
```

Use this for day-to-day development when compose is unavailable; it does **not** replace compose E2E for validating the emulator, real DAG scheduling, or live SSE from Event Hub.

---

## Environment variables

| Variable | Used by | Purpose |
|----------|---------|---------|
| `RUN_INTEGRATION_TESTS=1` | integration | Opt in to integration suite |
| `RUN_E2E_TESTS=1` | e2e, e2e_local | Opt in to E2E suites |
| `OUTBOX_DATABASE_URL` | integration, e2e_local | Postgres connection string |
| `UI_BASE_URL` | e2e compose | UI base URL (default `http://localhost:8081` on host; use `http://host.docker.internal:8081` inside Ralph agent) |
| `COPILOT_GITHUB_TOKEN` | Ralph agent (`env_file`) | GitHub token for Copilot CLI in the agent container |
| `INSTALL_DOCKER_CLI` | agent image build | `true` in `.env` when building `Dockerfile.ralph-agent` |
| `DOCKER_SOCKET` | agent socket mount | Host path (default `/var/run/docker.sock`) |

---

## CI suggestions

- **Unit:** always run `pytest tests/unit -v`.
- **Integration:** job with Postgres service or `OUTBOX_DATABASE_URL` + `RUN_INTEGRATION_TESTS=1`.
- **E2E compose:** job with Docker where `docker run alpine` works → `docker compose -f docker/docker-compose.yml up -d --build` → wait for health → `RUN_E2E_TESTS=1 pytest tests/e2e -v -m e2e` → teardown.

See the root [README.md](../README.md) for project-wide testing notes and [docker/README.md](../docker/README.md#ralph-agent) for agent + nested compose setup.
