# Airflow Outbox EventHub POC Requirements

## Purpose
This proof of concept demonstrates a reliable population-import pipeline that uses the outbox pattern to persist integration events in the same transaction as domain data changes, then publishes those events to Azure Event Hubs or the local emulator from Airflow.

## Functional requirements
- Users can upload a population CSV through a lightweight harness UI.
- The UI stores the file in `data/inbox/` and creates an `import_jobs` row with status `queued`.
- `file_ingest_dag` polls queued jobs, validates CSV headers (including required `id`), uses the CSV `id` as a stable `person_key`, and applies add, update, or delete behavior only when person field values change.
- All `population`, `crud_operations`, and `outbox` writes occur atomically in one database transaction.
- The outbox stores structured CloudEvent JSON with `import_job_id` correlation data.
- `outbox_publish_dag` publishes pending outbox rows to Event Hubs using CloudEvents AMQP binary binding and marks each row `published` or `failed` with retry metadata.
- The harness UI exposes job status, outbox status, and a live SSE feed backed by an Event Hub subscriber.

## Event requirements
- Event type prefix defaults to `io.mktp/population`.
- Event names use past-tense kebab-case: `person-added`, `person-updated`, `person-deleted`.
- Event subjects use `person/{person_key}`.
- Each CloudEvent includes `id`, `time`, `source`, `type`, `subject`, `datacontenttype`, `partitionkey`, and JSON `data`.
- `partitionkey` must equal the CloudEvent subject.

## Data requirements
- `import_jobs` tracks upload lifecycle and row counts.
- `population` stores the current state keyed by `person_key`, with an `id` column mirroring the CSV identifier.
- `crud_operations` records before and after audit snapshots.
- `outbox` is the durable outbox table with per-row publish state.

## Non-functional requirements
- Local mode must run fully with Docker Compose and the Event Hubs emulator.
- Azure mode must use Terraform and RBAC with `DefaultAzureCredential`.
- Unit tests, integration tests, and an optional e2e harness test are included.
- Documentation must be sufficient for another developer to run, debug, and reuse the messaging layer.
