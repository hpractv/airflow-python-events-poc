from messaging.events.population_events import PersonAdded, PersonUpdated, PersonDeleted


_AFTER = {"first_name": "Alice", "last_name": "Smith"}
_BEFORE = {"first_name": "Alice", "last_name": "Jones"}


def test_person_added_event_type():
    e = PersonAdded(person_key="k1", import_job_id="job1", after=_AFTER)
    assert e.event_type() == "io.mktp/population/person-added/1"


def test_person_added_subject():
    e = PersonAdded(person_key="k1", import_job_id="job1", after=_AFTER)
    assert e.event_subject() == "person/k1"


def test_person_added_data_includes_job_id():
    e = PersonAdded(person_key="k1", import_job_id="job1", after=_AFTER)
    assert e.data()["import_job_id"] == "job1"


def test_person_updated_data_shape():
    e = PersonUpdated(person_key="k1", import_job_id="job1", before=_BEFORE, after=_AFTER)
    d = e.data()
    assert "before" in d
    assert "after" in d
    assert d["import_job_id"] == "job1"


def test_person_deleted_data_shape():
    e = PersonDeleted(person_key="k1", import_job_id="job1", before=_BEFORE)
    d = e.data()
    assert "before" in d
    assert d["import_job_id"] == "job1"


def test_unique_ids():
    e1 = PersonAdded(person_key="k1", import_job_id="job1", after=_AFTER)
    e2 = PersonAdded(person_key="k1", import_job_id="job1", after=_AFTER)
    assert e1.event_id() != e2.event_id()
