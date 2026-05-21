from messaging.events.integration_event import IntegrationEvent
from messaging.events.population_events import PersonAdded, PersonUpdated, PersonDeleted
from messaging.events.event_type import EventType


_AFTER = {"first_name": "Alice", "last_name": "Smith"}
_BEFORE = {"first_name": "Alice", "last_name": "Jones"}


def test_person_added_event_type():
    e = PersonAdded(person_key="k1", import_job_id="job1", payload=_AFTER)
    assert PersonAdded.EVENT_TYPE == EventType("io.mktp/population", "person-added", 1)
    assert PersonAdded.EVENT_TYPE.full_type == "io.mktp/population/person-added/1"
    assert e.event_type == "io.mktp/population/person-added/1"


def test_person_added_subject():
    e = PersonAdded(person_key="k1", import_job_id="job1", payload=_AFTER)
    assert e.event_subject == "person/k1"


def test_person_added_data_includes_job_id():
    e = PersonAdded(person_key="k1", import_job_id="job1", payload=_AFTER)
    assert e.data["import_job_id"] == "job1"


def test_person_updated_data_shape():
    e = PersonUpdated(person_key="k1", import_job_id="job1", payload={"before": _BEFORE, "after": _AFTER})
    d = e.data
    assert "before" in d
    assert "after" in d
    assert d["import_job_id"] == "job1"


def test_person_deleted_data_shape():
    e = PersonDeleted(person_key="k1", import_job_id="job1", payload={"before": _BEFORE})
    d = e.data
    assert "before" in d
    assert d["import_job_id"] == "job1"


def test_unique_ids():
    e1 = PersonAdded(person_key="k1", import_job_id="job1", payload=_AFTER)
    e2 = PersonAdded(person_key="k1", import_job_id="job1", payload=_AFTER)
    assert e1.event_id != e2.event_id


def test_default_event_time_is_utc_naive():
    e = PersonAdded(person_key="k1", import_job_id="job1", payload=_AFTER)
    assert e.event_time.tzinfo is None


def test_person_added_matches_protocol():
    e = PersonAdded(person_key="k1", import_job_id="job1", payload=_AFTER)
    assert isinstance(e, IntegrationEvent)


def test_alias_constructors():
    added = PersonAdded(person_key="k1", import_job_id="job1", after=_AFTER)
    updated = PersonUpdated(person_key="k1", import_job_id="job1", before=_BEFORE, after=_AFTER)
    deleted = PersonDeleted(person_key="k1", import_job_id="job1", before=_BEFORE)

    assert added.data["first_name"] == "Alice"
    assert updated.data["before"] == _BEFORE
    assert updated.data["after"] == _AFTER
    assert deleted.data["before"] == _BEFORE
