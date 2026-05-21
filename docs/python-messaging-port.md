# Python Messaging Port Guide

## 1. Purpose
Copy the reusable messaging and outbox ideas; leave behind Airflow, the harness UI, and Terraform if your target service does not need them. This document focuses on moving the Python CloudEvent and Event Hub integration into a real application.

| Reuse in target project | Leave in the POC |
|---|---|
| `include/messaging/**` | `dags/` and Airflow config |
| outbox table pattern + publisher loop | harness UI and SSE feed |
| translator/converter tests | Terraform modules |
| domain event examples adapted to your model | sample population CSV |

## 2. C# → Python mapping
| C# concept | Python module | Notes |
|---|---|---|
| `IIntegrationEvent` | `include/messaging/events/integration_event.py` | Protocol for event metadata and payload |
| `EventType` | `include/messaging/events/event_type.py` | Validates past-tense kebab-case and version |
| `EventSubject` | `include/messaging/events/event_subject.py` | Formats `subject_type/subject_id` |
| `IntegrationEventExtensions.ToCloudEvent()` | `include/messaging/events/cloudevents/converter.py` | Creates structured CloudEvents |
| `StandardMktpExtensions` | `include/messaging/events/cloudevents/extensions.py` | `partitionkey` and optional `traceparent` |
| `CloudEventTranslator.ToAzureEventData()` | `include/messaging/eventhubs/translator.py` | AMQP binary binding to `EventData` |
| `IntegrationEventTypeRegistry` | `include/messaging/events/registry.py` | Holds default source and type prefix |
| `UnitOfWork.StoreEventsToOutbox` | `include/population/import_processor.py` | Example of transactionally writing domain rows plus outbox |

## 3. Package structure
Current layout:

```text
include/messaging/
├── events/
│   ├── integration_event.py
│   ├── event_type.py
│   ├── event_subject.py
│   ├── population_events.py
│   ├── registry.py
│   └── cloudevents/
│       ├── extensions.py
│       └── converter.py
└── eventhubs/
    └── translator.py
```

In a production service, publish this as an internal package such as `your_org.messaging` and keep domain-specific events in their own bounded-context package.

## 4. `IntegrationEvent` protocol
The protocol requires five methods: `event_id`, `event_type`, `event_subject`, `event_time`, and `data`. Together they provide everything needed to build a CloudEvent.

Example:

```python
@dataclass
class PersonAdded:
    person_key: str
    import_job_id: str
    after: dict[str, Any]

    def event_type(self) -> str:
        return "io.mktp/population/person-added/1"
```

## 5. `EventType` and `EventSubject`
`EventType` enforces the same naming rule used in the C# library: lowercase kebab-case plus a positive integer version. `EventSubject` standardizes `person/abc123` style subjects.

Rules of thumb:
- prefix with your org/domain, for example `io.mktp/population`
- use past-tense event names such as `person-added`
- version from `1` upward when payload shape changes

## 6. `to_cloud_event()`
`to_cloud_event()` builds a structured CloudEvent JSON object with:
- `specversion=1.0`
- `source`
- `type`
- `subject`
- `time`
- `datacontenttype=application/json`
- extension `partitionkey=subject`

Optional tracing can be added with `add_traceparent()`.

```python
ce = to_cloud_event(event, source="/poc-events")
```

## 7. Outbox pattern
Serialize CloudEvents inside the same transaction that mutates domain tables. In this POC the `events.cloud_event` column stores structured JSONB.

Pseudocode:

```text
BEGIN
  apply domain CRUD
  write audit rows
  for each domain event:
    ce = to_cloud_event(event)
    INSERT events(import_job_id, cloud_event, status='pending')
COMMIT
```

This aligns with the `UnitOfWork.cs` pattern from the C# sample: data and outbox rows either commit together or roll back together.

## 8. `cloud_event_translator`
`include/messaging/eventhubs/translator.py` converts a CloudEvent into Azure `EventData` using the AMQP binary binding. It is the Python analogue of `src/Mktp.Messaging.EventHubs.Publisher.CloudEvents/CloudEventTranslator.cs` in the reference C# repository.
- body = JSON bytes of `ce.data`
- `cloudEvents:*` application properties for standard attributes
- `message_id = ce["id"]`

Relevant attributes: `specversion`, `id`, `type`, `source`, `subject`, `time`, `datacontenttype`, `partitionkey`, and `traceparent`.

## 9. Publishing loop
Recommended publish transaction pseudocode:

```text
BEGIN
  rows = SELECT pending FOR UPDATE SKIP LOCKED LIMIT N
  send rows to Event Hub
  if success:
    UPDATE events SET status='published', published_at=now()
  else:
    UPDATE events SET retry_count=retry_count+1,
                     status=CASE WHEN retry_count+1 >= max THEN 'failed' ELSE 'pending' END,
                     last_error=?
COMMIT
```

That state machine is what keeps retries explicit and auditable.

## 10. Subscribing
The harness `ui/subscriber.py` shows the reverse decode path. It reads Event Hubs application properties with the `cloudEvents:` prefix, parses the JSON body, and reconstructs a dict with `attributes` and `data`. Production consumers can reuse the same decoding logic before handing off to business handlers.

## 11. Configuration
Key settings:
- `DEFAULT_EVENT_SOURCE`
- `DEFAULT_TYPE_PREFIX`
- `EVENTHUB_TARGET`
- `EVENTHUB_CONNECTION_STRING`
- `EVENTHUB_FQDN`
- `EVENTHUB_NAME`

Credential modes:
- local emulator → connection string
- Azure → `DefaultAzureCredential` with RBAC

## 12. Integration checklist
1. Copy `include/messaging/**` into your target package namespace.
2. Define your domain event dataclasses implementing the protocol.
3. Add an outbox table with `cloud_event`, `status`, timestamps, and retry fields.
4. Insert CloudEvents into that table inside your domain transaction.
5. Run a worker, cron, DAG, or service loop that publishes pending rows.
6. Reuse translator tests to confirm CloudEvent compatibility.

## 13. Testing when porting
Copy these tests or their intent:
- `test_event_type.py`
- `test_event_subject.py`
- `test_converter.py`
- `test_translator.py`
- publish state machine tests

Also add contract tests that compare emitted CloudEvent shapes with any existing C# publishers or subscribers in your estate.

## 14. Known gaps vs C# library
This POC does not include:
- AsyncAPI generation
- subscriber middleware/pipeline abstractions
- legacy Event Hub message formats
- platform-specific hosting helpers

It is intentionally a small, understandable slice centered on CloudEvents, the outbox pattern, and Event Hubs interoperability.
