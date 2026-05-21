import pytest
from messaging.events.event_type import EventType


def test_full_type():
    et = EventType("io.mktp/population", "person-added", 1)
    assert et.full_type == "io.mktp/population/person-added/1"


def test_str():
    et = EventType("io.mktp/population", "person-added", 1)
    assert str(et) == "io.mktp/population/person-added/1"


def test_invalid_name_not_kebab():
    with pytest.raises(ValueError, match="kebab"):
        EventType("io.mktp/population", "PersonAdded", 1)


def test_invalid_name_trailing_dash():
    with pytest.raises(ValueError):
        EventType("io.mktp/population", "person-added-", 1)


def test_invalid_name_not_past_tense():
    with pytest.raises(ValueError, match="kebab"):
        EventType("io.mktp/population", "person-add", 1)


def test_invalid_version():
    with pytest.raises(ValueError, match="version"):
        EventType("io.mktp/population", "person-added", 0)


def test_default_version():
    et = EventType("io.mktp/population", "person-added")
    assert et.version == 1
    assert et.full_type == "io.mktp/population/person-added/1"
