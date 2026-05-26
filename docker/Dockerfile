FROM apache/airflow:2.9.3-python3.11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc postgresql-client curl \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

USER airflow

# Providers: stay on Airflow 2.9 constraints (avoids upgrading Airflow 2.x → 3.x).
RUN pip install --no-cache-dir \
    --constraint /home/airflow/constraints.txt \
    'apache-airflow-providers-postgres'

# App deps only — do not reinstall apache-airflow.
RUN pip install --no-cache-dir \
    'cloudevents>=1.11.0,<3' \
    'azure-eventhub>=5.11.0' \
    'azure-identity>=1.16.0'

COPY --chown=airflow:root include/ /opt/airflow/include/
COPY --chown=airflow:root dags/ /opt/airflow/dags/

ENV PYTHONPATH=/opt/airflow/include
