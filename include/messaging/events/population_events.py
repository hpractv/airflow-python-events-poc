"""
Population bounded context integration events.

Mirrors the event type table from the epic:
  add    -> PersonAdded    (io.mktp/population/person-added/1)
  update -> PersonUpdated  (io.mktp/population/person-updated/1)
  delete -> PersonDeleted  (io.mktp/population/person-deleted/1)
"""
from __future__ import annotations
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from messaging.events.event_type import EventType
from messaging.events.event_subject import EventSubject

_PREFIX = "io.mktp/population"
_PERSON_ADDED_TYPE = EventType(_PREFIX, "person-added", 1)
_PERSON_UPDATED_TYPE = EventType(_PREFIX, "person-updated", 1)
_PERSON_DELETED_TYPE = EventType(_PREFIX, "person-deleted", 1)


@dataclass
class PersonAdded:
    """Emitted when a person row is inserted into population."""
    person_key: str
    import_job_id: str
    after: dict[str, Any]
    _id: str = field(default_factory=lambda: str(uuid.uuid4()))
    _time: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    def event_id(self) -> str:
        return self._id

    def event_type(self) -> str:
        return _PERSON_ADDED_TYPE.full_type

    def event_subject(self) -> str:
        return str(EventSubject("person", self.person_key))

    def event_time(self) -> datetime:
        return self._time

    def data(self) -> dict:
        return {"import_job_id": self.import_job_id, **self.after}


@dataclass
class PersonUpdated:
    """Emitted when a person row is updated in population."""
    person_key: str
    import_job_id: str
    before: dict[str, Any]
    after: dict[str, Any]
    _id: str = field(default_factory=lambda: str(uuid.uuid4()))
    _time: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    def event_id(self) -> str:
        return self._id

    def event_type(self) -> str:
        return _PERSON_UPDATED_TYPE.full_type

    def event_subject(self) -> str:
        return str(EventSubject("person", self.person_key))

    def event_time(self) -> datetime:
        return self._time

    def data(self) -> dict:
        return {
            "import_job_id": self.import_job_id,
            "before": self.before,
            "after": self.after,
        }


@dataclass
class PersonDeleted:
    """Emitted when a person row is deleted from population."""
    person_key: str
    import_job_id: str
    before: dict[str, Any]
    _id: str = field(default_factory=lambda: str(uuid.uuid4()))
    _time: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    def event_id(self) -> str:
        return self._id

    def event_type(self) -> str:
        return _PERSON_DELETED_TYPE.full_type

    def event_subject(self) -> str:
        return str(EventSubject("person", self.person_key))

    def event_time(self) -> datetime:
        return self._time

    def data(self) -> dict:
        return {"import_job_id": self.import_job_id, "before": self.before}
