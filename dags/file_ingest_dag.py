"""
file_ingest_dag — polls import_jobs for queued jobs and processes each CSV.

Transaction semantics: ALL of population CRUD + crud_operations + events outbox
rows are committed atomically. On failure the job is marked failed, no partial state.
"""
from __future__ import annotations
import logging
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

log = logging.getLogger(__name__)


def _ingest(**context):
    import sys
    sys.path.insert(0, "/opt/airflow/include")

    from population.db import get_connection, import_jobs
    from population.import_processor import process_import
    from sqlalchemy import select

    with get_connection() as conn:
        row = conn.execute(
            select(import_jobs)
            .where(import_jobs.c.status == "queued")
            .order_by(import_jobs.c.created_at)
            .limit(1)
        ).fetchone()

        if row is None:
            log.info("No queued import jobs found.")
            return

        job_id = str(row.id)
        csv_path = row.stored_path
        log.info("Processing import job %s: %s", job_id, csv_path)

        result = process_import(job_id, csv_path, conn)
        log.info("Import result: %s", result)


with DAG(
    dag_id="file_ingest_dag",
    schedule="* * * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["poc", "ingest"],
) as dag:
    PythonOperator(
        task_id="ingest_file",
        python_callable=_ingest,
    )
