# Docker assets

This directory holds Compose stacks, Dockerfiles, and config used to run the POC locally and from a Ralph agent container. Run all `docker compose` commands from the **repository root** unless noted otherwise.

## Quick reference

| Activity | Compose file | Typical command |
|----------|--------------|-----------------|
| Run the POC stack (local dev, manual E2E) | `docker-compose.yml` | `docker compose -f docker/docker-compose.yml up -d --build` |
| Ralph agent container (loop dev / nested E2E) | `docker-compose.agents.yml` | Configure in Ralph Settings → Docker Agents; see [Ralph agent](#ralph-agent) |
| Makefile shortcuts | `docker-compose.yml` | `make up`, `make down`, `make build` |
| Terraform local module | `docker-compose.yml` | `infra/terraform/modules/local-docker` shells out to this stack |

## File catalog

### Application stack (POC runtime)

Used whenever you bring up Postgres, Airflow, the Event Hubs emulator, and the upload UI.

| File | Purpose | Used by |
|------|---------|---------|
| [`docker-compose.yml`](docker-compose.yml) | Full local stack: `postgres`, `azurite`, `airflow-init`, `airflow-webserver`, `airflow-scheduler`, `eventhub-emulator`, `ui` | Local dev, `make up`/`down`/`build`, full E2E (`pytest -m e2e`), Terraform `local-docker`, Ralph agent (nested compose) |
| [`Dockerfile`](Dockerfile) | Extends `apache/airflow:2.9.3-python3.11` with app deps and copies `dags/` + `include/` | `docker-compose.yml` (`x-airflow-common` build) |
| [`init-db.sh`](init-db.sh) | Postgres entrypoint hook: creates `app` database and applies `include/sql/001_schema.sql` | `docker-compose.yml` → `postgres` volume mount |
| [`emulator-config.json`](emulator-config.json) | Event Hubs emulator namespace/entity config | `docker-compose.yml` → `eventhub-emulator` volume mount |
| [`eventhub-emulator.Dockerfile`](eventhub-emulator.Dockerfile) | Wraps `mcr.microsoft.com/azure-messaging/eventhubs-emulator` with a custom healthcheck binary | `docker-compose.yml` → `eventhub-emulator` build |
| [`eventhub-emulator-healthcheck.go`](eventhub-emulator-healthcheck.go) | Small Go program compiled into the emulator image for reliable `healthy` status | `eventhub-emulator.Dockerfile` build stage only |

**Related (not in this folder):** [`ui/Dockerfile`](../ui/Dockerfile) is built by the `ui` service in `docker-compose.yml`.

**Environment:** Paths use `RALPH_REPO_ROOT` (default `..` relative to the compose file) so the same compose works from the repo root and from a Ralph agent with a bind-mounted workspace. See [`.env.example`](../.env.example).

### Ralph agent (loop development only)

Not required to run the POC on your host. Used when Ralph runs agents in Docker with optional nested Docker for task 13 (full-stack E2E).

| File | Purpose | Used by |
|------|---------|---------|
| [`docker-compose.agents.yml`](docker-compose.agents.yml) | Long-lived `ralph-agent` service: repo bind mount, host Docker socket, test env defaults | Ralph Settings → Compose file: `docker/docker-compose.agents.yml` |
| [`Dockerfile.ralph-agent`](Dockerfile.ralph-agent) | Agent image: git, Python, pytest/testcontainers, optional Copilot/Claude, optional Docker CLI | `docker-compose.agents.yml` build |

Configure in Ralph:

1. **Docker Agents → Compose file:** `docker/docker-compose.agents.yml`
2. **Allow agents to run Docker** — required for nested `docker compose -f docker/docker-compose.yml` (E2E task)
3. Put agent auth tokens in repo-root [`.env`](../.env) (`COPILOT_GITHUB_TOKEN`, `GH_TOKEN`, etc.). The compose file loads them via `env_file` only — do not duplicate those keys under `environment:` with `${VAR:-}` or an empty host env will override `.env` and Copilot will fail with “No authentication information found”.
4. Optional env vars in [`.env.example`](../.env.example) (`INSTALL_DOCKER_CLI`, `DOCKER_SOCKET`, `UI_BASE_URL`, etc.)

The application stack image remains [`Dockerfile`](Dockerfile); the agent image does not replace Airflow.

## Which activities need which files

| Activity | Stack files | Agent files |
|----------|-------------|-------------|
| Run POC locally (`make up`, README quick start) | All stack files | — |
| Full E2E against Compose (`RUN_E2E_TESTS=1 pytest tests/e2e -m e2e`) | All stack files | — (on host) or stack via agent + agent files (in Ralph) |
| Local E2E without Compose (`test_harness_local.py`, `make test-e2e-local`) | — | — |
| Unit / integration tests | — | — |
| Terraform `local-docker` apply | `docker-compose.yml` (+ stack deps) | — |
| Azure / real Event Hub (`EVENTHUB_TARGET=azure`) | Stack; emulator mainly for local target | — |
| Ralph plan/dev/QA without Docker agent | — | — |
| Ralph loop with Docker agent + nested E2E | All stack files | `docker-compose.agents.yml`, `Dockerfile.ralph-agent` |

## Services in `docker-compose.yml`

| Service | Port(s) | Notes |
|---------|---------|--------|
| `postgres` | 5432 | Airflow metadata DB + `app` DB (outbox) |
| `azurite` | 10000–10002 | Blob/metadata backing for the emulator |
| `airflow-init` | — | One-shot DB init and admin user |
| `airflow-webserver` | 8080 | Airflow UI |
| `airflow-scheduler` | — | Runs DAGs |
| `eventhub-emulator` | 5672, 5300 | Local Event Hubs; image tag `airflow-eventhub-emulator:local` |
| `ui` | 8081 | CSV upload, job status, SSE stream |

## Common commands

From the repository root:

```bash
# Start / stop / rebuild application stack
docker compose -f docker/docker-compose.yml up -d --build
docker compose -f docker/docker-compose.yml down
docker compose -f docker/docker-compose.yml build

# Validate compose config
docker compose -f docker/docker-compose.yml config

# Makefile equivalents
make up
make down
make build
```

Full E2E (stack must be healthy):

```bash
RUN_E2E_TESTS=1 pytest tests/e2e -v -m e2e
```

## Troubleshooting

- **Path errors:** Always pass `-f docker/docker-compose.yml` from the repo root; volume mounts assume `RALPH_REPO_ROOT` points at the repo root.
- **Emulator not healthy:** Rebuild `eventhub-emulator` so the healthcheck binary is present: `docker compose -f docker/docker-compose.yml build eventhub-emulator`.
- **Ralph nested compose:** `RALPH_REPO_ROOT` inside the agent must match the bind-mount source path on the host (see comments in `docker-compose.agents.yml`).
