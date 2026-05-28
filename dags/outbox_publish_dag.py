"""
outbox_publish_dag — picks up pending outbox events and sends to Event Hub.

Transaction semantics:
  BEGIN -> SELECT pending FOR UPDATE SKIP LOCKED ->
  send to Event Hub -> UPDATE status -> COMMIT

On send failure: increment retry_count; mark 'failed' after 3 retries.
"""
from __future__ import annotations
import logging
import os
from datetime import datetime, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator

log = logging.getLogger(__name__)

_MAX_RETRIES = 3
_BATCH_LIMIT = 500


def _publish(**context):
    import sys
    sys.path.insert(0, "/opt/airflow/include")

    from population.db import get_engine
    from messaging.eventhubs.translator import to_azure_event_data
    from cloudevents.v1.http import CloudEvent
    from sqlalchemy import text
    from azure.eventhub import EventHubProducerClient

    target = os.environ.get("EVENTHUB_TARGET", "local")
    eh_name = os.environ["EVENTHUB_NAME"]

    if target == "azure":
        from azure.identity import DefaultAzureCredential
        fqdn = os.environ["EVENTHUB_FQDN"]
        producer = EventHubProducerClient(
            fully_qualified_namespace=fqdn,
            eventhub_name=eh_name,
            credential=DefaultAzureCredential(),
        )
    else:
        conn_str = os.environ["EVENTHUB_CONNECTION_STRING"]
        producer = EventHubProducerClient.from_connection_string(
            conn_str, eventhub_name=eh_name
        )

    engine = get_engine()
    with engine.begin() as conn:
        rows = conn.execute(
            text(
                "SELECT id, cloud_event FROM outbox "
                "WHERE status = 'pending' "
                "ORDER BY inserted_at "
                "FOR UPDATE SKIP LOCKED "
                f"LIMIT {_BATCH_LIMIT}"
            )
        ).fetchall()

        if not rows:
            log.info("No pending events to publish.")
            return

        log.info("Publishing %d events to Event Hub.", len(rows))

        sent_ids = []
        failed_ids = []
        send_error = None

        try:
            with producer:
                batch = producer.create_batch()
                for row in rows:
                    ce_dict = row.cloud_event
                    attrs = {k: v for k, v in ce_dict.items() if k != "data" and v is not None}
                    ce = CloudEvent(attributes=attrs, data=ce_dict.get("data"))
                    ed = to_azure_event_data(ce)
                    try:
                        batch.add(ed)
                    except ValueError:
                        producer.send_batch(batch)
                        batch = producer.create_batch()
                        batch.add(ed)
                if len(batch) > 0:
                    producer.send_batch(batch)
            sent_ids = [str(row.id) for row in rows]
        except Exception as exc:
            send_error = str(exc)
            log.error("Event Hub send failed: %s", exc)
            failed_ids = [str(row.id) for row in rows]

        now = datetime.now(timezone.utc)

        if sent_ids:
            conn.execute(
                text(
                    "UPDATE outbox SET status='published', published_at=:now "
                    "WHERE id = ANY(CAST(:ids AS uuid[]))"
                ),
                {"now": now, "ids": sent_ids},
            )
            log.info("Marked %d events as published.", len(sent_ids))

        if failed_ids:
            conn.execute(
                text(
                    "UPDATE outbox SET "
                    "retry_count = retry_count + 1, "
                    "last_error = :err, "
                    f"status = CASE WHEN retry_count + 1 >= {_MAX_RETRIES} THEN 'failed' ELSE 'pending' END "
                    "WHERE id = ANY(CAST(:ids AS uuid[]))"
                ),
                {"err": send_error, "ids": failed_ids},
            )


with DAG(
    dag_id="outbox_publish_dag",
    schedule="*/1 * * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["poc", "publish"],
) as dag:
    PythonOperator(
        task_id="publish_events",
        python_callable=_publish,
    )
