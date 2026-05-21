FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    'fastapi>=0.110.0' \
    'uvicorn[standard]>=0.29.0' \
    'sse-starlette>=2.0.0' \
    'azure-eventhub>=5.11.0' \
    'azure-identity>=1.16.0' \
    'cloudevents>=1.11.0' \
    'psycopg2-binary>=2.9' \
    'sqlalchemy>=2.0' \
    'python-multipart>=0.0.9'

COPY . /app/

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8081"]
