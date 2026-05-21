from messaging.events.event_subject import EventSubject


def test_str():
    es = EventSubject("person", "abc123")
    assert str(es) == "person/abc123"


def test_immutable():
    es = EventSubject("person", "key1")
    assert es.subject_type == "person"
    assert es.subject_id == "key1"
