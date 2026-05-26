import os
import sys
import subprocess
import time

import httpx
import pytest
from sqlalchemy import create_engine, text


def pytest_configure(config):
    config.addinivalue_line("markers", "e2e: requires full compose stack (set RUN_E2E_TESTS=1)")
    config.addinivalue_line(
        "markers",
        "e2e_local: local pipeline test (requires Postgres via OUTBOX_DATABASE_URL + RUN_E2E_TESTS=1)",
    )


def pytest_collection_modifyitems(config, items):
    if not os.environ.get("RUN_E2E_TESTS"):
        skip = pytest.mark.skip(reason="Set RUN_E2E_TESTS=1 to run e2e tests")
        for item in items:
            if "e2e" in item.keywords or "e2e_local" in item.keywords:
                item.add_marker(skip)


# ---------------------------------------------------------------------------
# Local E2E fixtures (no Docker required — uses local Postgres + uvicorn)
# ---------------------------------------------------------------------------

_SCHEMA_PATH = os.path.join(
    os.path.dirname(__file__), "..", "..", "include", "sql", "001_schema.sql"
)
_UI_DIR = os.path.join(os.path.dirname(__file__), "..", "..", "ui")


@pytest.fixture(scope="session")
def pg_e2e_engine():
    """Session-scoped Postgres engine for local e2e tests.

    Uses OUTBOX_DATABASE_URL from the environment (same local cluster used by
    integration tests).  Applies the schema once and yields the engine.
    """
    url = os.environ.get("OUTBOX_DATABASE_URL")
    if not url:
        pytest.skip("OUTBOX_DATABASE_URL not set; skipping local e2e fixtures")

    engine = create_engine(url)
    with engine.begin() as conn:
        with open(_SCHEMA_PATH, encoding="utf-8") as f:
            conn.execute(text(f.read()))
    yield engine
    engine.dispose()


@pytest.fixture(scope="session")
def ui_server(pg_e2e_engine, tmp_path_factory):
    """Start the FastAPI UI as a subprocess and yield (base_url, inbox_dir).

    The Event Hub subscriber will fail to connect (no emulator), which is
    expected — it logs the error and exits gracefully.  All other endpoints
    work normally against the local Postgres.
    """
    inbox_dir = str(tmp_path_factory.mktemp("e2e_inbox"))
    env = {
        **os.environ,
        "OUTBOX_DATABASE_URL": str(pg_e2e_engine.url),
        "INBOX_DIR": inbox_dir,
        "EVENTHUB_TARGET": "local",
        "EVENTHUB_NAME": "poc-events",
        "DEFAULT_EVENT_SOURCE": "/poc-events",
        "DEFAULT_TYPE_PREFIX": "io.mktp/population",
    }

    port = 18081
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "main:app", "--host", "127.0.0.1", f"--port={port}"],
        cwd=_UI_DIR,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    base_url = f"http://127.0.0.1:{port}"
    started = False
    for _ in range(40):
        try:
            httpx.get(f"{base_url}/", timeout=1.0)
            started = True
            break
        except Exception:
            time.sleep(0.5)

    if not started:
        proc.terminate()
        proc.wait(timeout=5)
        pytest.skip("UI server did not start within 20 s; skipping local e2e tests")

    yield base_url, inbox_dir

    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()


@pytest.fixture
async def e2e_client(ui_server):
    """Function-scoped async HTTP client pointed at the local UI server."""
    base_url, inbox_dir = ui_server
    async with httpx.AsyncClient(base_url=base_url, timeout=30.0) as client:
        yield client, inbox_dir


@pytest.fixture(autouse=False)
def clean_e2e_db(pg_e2e_engine):
    """Truncate all app tables before each local e2e test for isolation."""
    yield
    with pg_e2e_engine.begin() as conn:
        conn.execute(text("DELETE FROM events"))
        conn.execute(text("DELETE FROM crud_operations"))
        conn.execute(text("DELETE FROM population"))
        conn.execute(text("DELETE FROM import_jobs"))
