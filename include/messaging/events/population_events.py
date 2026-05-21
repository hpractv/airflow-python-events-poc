"""
Population bounded context integration events.

Mirrors the event type table from the epic:
  add    -> PersonAdded    (io.mktp/population/person-added/1)
  update -> PersonUpdated  (io.mktp/population/person-updated/1)
  delete -> PersonDeleted  (io.mktp/population/person-deleted/1)
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, ClassVar, Mapping
from uuid import uuid4

from messaging.events.event_subject import EventSubject
from messaging.events.event_type import EventType


@dataclass(init=False)
class PersonAdded:
    """Emitted when a person row is inserted into population."""

    person_key: str
    import_job_id: str
    payload: dict[str, Any]
    _event_id: str = field(init=False, repr=False, compare=False)
    _event_time: datetime = field(init=False, repr=False, compare=False)

    EVENT_TYPE: ClassVar[EventType] = EventType("io.mktp/population", "person-added", 1)

    def __init__(
        self,
        person_key: str,
        import_job_id: str,
        payload: Mapping[str, Any] | None = None,
        *,
        after: Mapping[str, Any] | None = None,
        event_id: str | None = None,
        event_time: datetime | None = None,
    ) -> None:
        if payload is None:
            if after is None:
                raise TypeError("PersonAdded requires payload or after")
            payload = after
        elif after is not None:
            raise TypeError("pass either payload or after, not both")

        self.person_key = person_key
        self.import_job_id = import_job_id
        self.payload = dict(payload)
        self._event_id = str(event_id or uuid4())
        self._event_time = event_time or datetime.utcnow()

    @property
    def event_id(self) -> str:
        return self._event_id

    @property
    def event_type(self) -> str:
        return self.EVENT_TYPE.full_type

    @property
    def event_subject(self) -> str:
        return str(EventSubject("person", self.person_key))

    @property
    def event_time(self) -> datetime:
        return self._event_time

    @property
    def data(self) -> dict[str, Any]:
        return {**self.payload, "import_job_id": self.import_job_id}


@dataclass(init=False)
class PersonUpdated:
    """Emitted when a person row is updated in population."""

    person_key: str
    import_job_id: str
    payload: dict[str, Any]
    _event_id: str = field(init=False, repr=False, compare=False)
    _event_time: datetime = field(init=False, repr=False, compare=False)

    EVENT_TYPE: ClassVar[EventType] = EventType("io.mktp/population", "person-updated", 1)

    def __init__(
        self,
        person_key: str,
        import_job_id: str,
        payload: Mapping[str, Any] | None = None,
        *,
        before: Mapping[str, Any] | None = None,
        after: Mapping[str, Any] | None = None,
        event_id: str | None = None,
        event_time: datetime | None = None,
    ) -> None:
        if payload is None:
            if before is None or after is None:
                raise TypeError("PersonUpdated requires payload or before and after")
            payload = {"before": before, "after": after}
        elif before is not None or after is not None:
            raise TypeError("pass either payload or before/after, not both")

        self.person_key = person_key
        self.import_job_id = import_job_id
        self.payload = dict(payload)
        self._event_id = str(event_id or uuid4())
        self._event_time = event_time or datetime.utcnow()

    @property
    def event_id(self) -> str:
        return self._event_id

    @property
    def event_type(self) -> str:
        return self.EVENT_TYPE.full_type

    @property
    def event_subject(self) -> str:
        return str(EventSubject("person", self.person_key))

    @property
    def event_time(self) -> datetime:
        return self._event_time

    @property
    def data(self) -> dict[str, Any]:
        return {**self.payload, "import_job_id": self.import_job_id}


@dataclass(init=False)
class PersonDeleted:
    """Emitted when a person row is deleted from population."""

    person_key: str
    import_job_id: str
    payload: dict[str, Any]
    _event_id: str = field(init=False, repr=False, compare=False)
    _event_time: datetime = field(init=False, repr=False, compare=False)

    EVENT_TYPE: ClassVar[EventType] = EventType("io.mktp/population", "person-deleted", 1)

    def __init__(
        self,
        person_key: str,
        import_job_id: str,
        payload: Mapping[str, Any] | None = None,
        *,
        before: Mapping[str, Any] | None = None,
        event_id: str | None = None,
        event_time: datetime | None = None,
    ) -> None:
        if payload is None:
            if before is None:
                raise TypeError("PersonDeleted requires payload or before")
            payload = {"before": before}
        elif before is not None:
            raise TypeError("pass either payload or before, not both")

        self.person_key = person_key
        self.import_job_id = import_job_id
        self.payload = dict(payload)
        self._event_id = str(event_id or uuid4())
        self._event_time = event_time or datetime.utcnow()

    @property
    def event_id(self) -> str:
        return self._event_id

    @property
    def event_type(self) -> str:
        return self.EVENT_TYPE.full_type

    @property
    def event_subject(self) -> str:
        return str(EventSubject("person", self.person_key))

    @property
    def event_time(self) -> datetime:
        return self._event_time

    @property
    def data(self) -> dict[str, Any]:
        return {**self.payload, "import_job_id": self.import_job_id}
