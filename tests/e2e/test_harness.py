import asyncio
import contextlib
import json
import os
import time
import uuid

import pytest
import httpx

pytestmark = pytest.mark.e2e

UI_BASE_URL = os.environ.get("UI_BASE_URL", "http://localhost:8081")


@pytest.fixture
def csv_fixture(tmp_path):
    run_tag = uuid.uuid4().hex[:8]
    rows = [
        "id,firstName,lastName,zipCode,streetAddress,city,state,number,gender,middleName",
    ]
    for i in range(10):
        zip_code = f"{90000 + ((int(run_tag[:4], 16) + i) % 10000):05d}"
        rows.append(
            f"e2e-{run_tag}-{i},E2EFirst-{run_tag}-{i},E2ELast-{run_tag}-{i},{zip_code},"
            f"E2E-{run_tag}-{i} Test Ave,TestCity,TX,{i},M,"
        )
    p = tmp_path / "e2e_test.csv"
    p.write_text("\n".join(rows), encoding="utf-8")
    return p


def _parse_sse_event(lines: list[str]) -> dict | None:
    data_lines = []
    for line in lines:
        if line.startswith("data:"):
            data_lines.append(line[5:].lstrip())
    if not data_lines:
        return None

    payload = json.loads("\n".join(data_lines))
    if payload.get("heartbeat"):
        return None
    return payload


async def _collect_sse_events(client: httpx.AsyncClient, job_id: str, expected_count: int, timeout: float) -> list[dict]:
    events: list[dict] = []
    seen_event_ids: set[str] = set()

    async with client.stream("GET", f"/jobs/{job_id}/stream") as response:
        response.raise_for_status()
        event_lines: list[str] = []
        try:
            async with asyncio.timeout(timeout):
                async for line in response.aiter_lines():
                    if line == "":
                        payload = _parse_sse_event(event_lines)
                        event_lines = []
                        if payload is None:
                            continue

                        attributes = payload.get("attributes") or {}
                        data = payload.get("data") or {}
                        assert data.get("import_job_id") == job_id, payload
                        assert attributes.get("partitionkey") == attributes.get("subject"), payload

                        event_id = attributes.get("id")
                        if event_id and event_id in seen_event_ids:
                            continue
                        if event_id:
                            seen_event_ids.add(event_id)

                        events.append(payload)
                        if len(events) >= expected_count:
                            return events
                        continue

                    event_lines.append(line)
        except TimeoutError as exc:
            raise AssertionError(
                f"Timed out waiting for {expected_count} SSE CloudEvents for job {job_id}; "
                f"received {len(events)}"
            ) from exc

    raise AssertionError(
        f"SSE stream closed before {expected_count} events arrived for job {job_id}; "
        f"received {len(events)}"
    )


@pytest.mark.asyncio
async def test_upload_and_pipeline(csv_fixture):
    async with httpx.AsyncClient(base_url=UI_BASE_URL, timeout=30.0) as client:
        with open(csv_fixture, "rb") as f:
            resp = await client.post("/upload", files={"file": ("e2e_test.csv", f, "text/csv")})
        assert resp.status_code == 200
        job_id = resp.json()["job_id"]

        sse_task = asyncio.create_task(_collect_sse_events(client, job_id, 10, 150.0))

        try:
            deadline = time.time() + 60
            job = None
            while time.time() < deadline:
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
                r = await client.get(f"/jobs/{job_id}")
                ec = r.json().get("event_counts", {})
                if ec.get("published", 0) == 10 and ec.get("pending", 0) == 0:
                    break
                await asyncio.sleep(2)
            assert ec.get("published", 0) == 10, f"Not all events published: {ec}"
            assert ec.get("pending", 0) == 0, f"Unexpected pending events remain: {ec}"

            sse_events = await sse_task
            assert len(sse_events) >= 10, f"Expected at least 10 SSE events, got {len(sse_events)}"
        finally:
            if not sse_task.done():
                sse_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await sse_task
