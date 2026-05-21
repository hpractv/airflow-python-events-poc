import json
import pytest
from messaging.events.population_events import PersonAdded
from messaging.events.cloudevents.converter import to_cloud_event
from messaging.eventhubs.translator import to_azure_event_data, from_azure_event_data


@pytest.fixture(autouse=True)
def set_env(monkeypatch):
    monkeypatch.setenv("DEFAULT_EVENT_SOURCE", "/poc-events")


def _make_event_data():
    e = PersonAdded(person_key="k1", import_job_id="j1", payload={"first_name": "Alice"})
    ce = to_cloud_event(e)
    return to_azure_event_data(ce), ce


def test_has_cloudevents_type_property():
    ed, _ = _make_event_data()
    props = ed.properties or {}
    assert "cloudEvents:type" in props


def test_has_cloudevents_source_property():
    ed, _ = _make_event_data()
    assert "cloudEvents:source" in ed.properties


def test_has_cloudevents_subject_property():
    ed, _ = _make_event_data()
    assert "cloudEvents:subject" in ed.properties


def test_body_is_json_bytes():
    ed, _ = _make_event_data()
    body = ed.body_as_str()
    data = json.loads(body)
    assert data["import_job_id"] == "j1"


def test_message_id_equals_event_id():
    ed, ce = _make_event_data()
    assert ed.message_id == ce["id"]


def test_round_trip():
    ed, _ = _make_event_data()
    decoded = from_azure_event_data(ed)
    assert decoded["data"]["import_job_id"] == "j1"
    assert decoded["attributes"]["type"] == "io.mktp/population/person-added/1"
