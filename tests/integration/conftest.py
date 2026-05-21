import os
import pytest
from sqlalchemy import create_engine, text


def pytest_configure(config):
    config.addinivalue_line("markers", "integration: requires Postgres (set RUN_INTEGRATION_TESTS=1)")


def pytest_collection_modifyitems(config, items):
    if not os.environ.get("RUN_INTEGRATION_TESTS"):
        skip = pytest.mark.skip(reason="Set RUN_INTEGRATION_TESTS=1 to run integration tests")
        for item in items:
            if "integration" in item.keywords:
                item.add_marker(skip)


@pytest.fixture(scope="session")
def pg_engine():
    schema_path = os.path.join(
        os.path.dirname(__file__), "..", "..", "include", "sql", "001_schema.sql"
    )

    # Prefer an explicit URL from env (e.g. local pg_ctlcluster Postgres).
    direct_url = os.environ.get("OUTBOX_DATABASE_URL")
    if direct_url:
        engine = create_engine(direct_url)
        with engine.begin() as conn:
            with open(schema_path, encoding="utf-8") as f:
                conn.execute(text(f.read()))
        yield engine
        engine.dispose()
        return

    # Fall back to testcontainers when Docker is available.
    try:
        from testcontainers.postgres import PostgresContainer
    except ImportError:
        pytest.skip("testcontainers not installed and OUTBOX_DATABASE_URL not set")

    try:
        with PostgresContainer("postgres:16") as pg:
            engine = create_engine(pg.get_connection_url())
            with engine.begin() as conn:
                with open(schema_path, encoding="utf-8") as f:
                    conn.execute(text(f.read()))
            yield engine
    except Exception as exc:
        pytest.skip(f"Docker not available for testcontainers: {exc}")
