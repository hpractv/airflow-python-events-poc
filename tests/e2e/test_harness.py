import asyncio
import os
import time
import pytest
import httpx

pytestmark = pytest.mark.e2e

UI_BASE_URL = os.environ.get("UI_BASE_URL", "http://localhost:8081")


@pytest.fixture
def csv_fixture(tmp_path):
    rows = [
        "firstName,lastName,zipCode,streetAddress,city,state,number,gender,middleName",
    ]
    for i in range(10):
        rows.append(f"E2EFirst{i},E2ELast{i},9{i:04d},E2E{i} Test Ave,TestCity,TX,{i},M,")
    p = tmp_path / "e2e_test.csv"
    p.write_text("\n".join(rows), encoding="utf-8")
    return p


@pytest.mark.asyncio
async def test_upload_and_pipeline(csv_fixture):
    async with httpx.AsyncClient(base_url=UI_BASE_URL, timeout=30.0) as client:
        with open(csv_fixture, "rb") as f:
            resp = await client.post("/upload", files={"file": ("e2e_test.csv", f, "text/csv")})
        assert resp.status_code == 200
        job_id = resp.json()["job_id"]

    deadline = time.time() + 60
    job = None
    while time.time() < deadline:
        async with httpx.AsyncClient(base_url=UI_BASE_URL, timeout=10.0) as client:
            r = await client.get(f"/jobs/{job_id}")
        job = r.json()
        if job["status"] in ("done", "failed"):
            break
        await asyncio.sleep(2)
    assert job is not None
    assert job["status"] == "done", f"Job did not complete: {job}"
    assert job["crud_counts"].get("add", 0) == 10

    deadline = time.time() + 120
    ec = {}
    while time.time() < deadline:
        async with httpx.AsyncClient(base_url=UI_BASE_URL, timeout=10.0) as client:
            r = await client.get(f"/jobs/{job_id}")
        ec = r.json().get("event_counts", {})
        if ec.get("published", 0) == 10 and ec.get("pending", 0) == 0:
            break
        await asyncio.sleep(2)
    assert ec.get("published", 0) == 10, f"Not all events published: {ec}"
