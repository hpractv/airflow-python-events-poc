FROM apache/airflow:2.9.3-python3.11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc libpq-dev postgresql-client curl \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

USER airflow

RUN pip install --no-cache-dir \
    'apache-airflow-providers-postgres' \
    'cloudevents>=1.11.0' \
    'azure-eventhub>=5.11.0' \
    'azure-identity>=1.16.0' \
    'sqlalchemy>=2.0' \
    'psycopg2-binary>=2.9'

COPY --chown=airflow:root include/ /opt/airflow/include/
COPY --chown=airflow:root dags/ /opt/airflow/dags/

ENV PYTHONPATH=/opt/airflow/include
