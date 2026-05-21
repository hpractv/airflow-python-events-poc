from datetime import datetime

import pytest
from cloudevents.v1.http import CloudEvent
from messaging.events.population_events import PersonAdded
from messaging.events.cloudevents.converter import to_cloud_event


@pytest.fixture(autouse=True)
def set_env(monkeypatch):
    monkeypatch.setenv("DEFAULT_EVENT_SOURCE", "/poc-events")


def test_returns_cloud_event():
    e = PersonAdded(person_key="k1", import_job_id="j1", payload={"first_name": "Alice"})
    ce = to_cloud_event(e)
    assert isinstance(ce, CloudEvent)


def test_specversion():
    e = PersonAdded(person_key="k1", import_job_id="j1", payload={})
    ce = to_cloud_event(e)
    assert ce["specversion"] == "1.0"


def test_type():
    e = PersonAdded(person_key="k1", import_job_id="j1", payload={})
    ce = to_cloud_event(e)
    assert ce["type"] == "io.mktp/population/person-added/1"


def test_datacontenttype():
    e = PersonAdded(person_key="k1", import_job_id="j1", payload={})
    ce = to_cloud_event(e)
    assert ce["datacontenttype"] == "application/json"


def test_time_uses_event_time():
    e = PersonAdded(person_key="k1", import_job_id="j1", payload={})
    ce = to_cloud_event(e)
    assert isinstance(ce["time"], datetime)
    assert ce["time"] == e.event_time


def test_partition_key_equals_subject():
    e = PersonAdded(person_key="k1", import_job_id="j1", payload={})
    ce = to_cloud_event(e)
    assert ce.get("partitionkey") == ce["subject"]


def test_data_contains_import_job_id():
    e = PersonAdded(person_key="k1", import_job_id="j1", payload={})
    ce = to_cloud_event(e)
    assert ce.data["import_job_id"] == "j1"


def test_source_from_env(monkeypatch):
    monkeypatch.setenv("DEFAULT_EVENT_SOURCE", "/test-events")
    e = PersonAdded(person_key="k1", import_job_id="j1", payload={})
    ce = to_cloud_event(e)
    assert ce["source"] == "/test-events"
