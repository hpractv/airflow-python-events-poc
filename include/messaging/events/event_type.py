"""
Python port of EventType from im-practices/cloud-events.
src/Mktp.Messaging.Events/EventType.cs
"""
from __future__ import annotations
import re
from dataclasses import dataclass

_KEBAB_RE = re.compile(r'^[a-z][a-z0-9]*(-[a-z][a-z0-9]*)*$')


@dataclass(frozen=True)
class EventType:
    """
    Builds the CloudEvent 'type' attribute.

    Example:
        EventType('io.mktp/population', 'person-added', 1)
        -> full_type == 'io.mktp/population/person-added/1'
    """
    prefix: str
    name: str
    version: int = 1

    def __post_init__(self) -> None:
        if not _KEBAB_RE.match(self.name):
            raise ValueError(
                f"EventType name must be kebab-case (past-tense recommended): {self.name!r}"
            )
        if self.version < 1:
            raise ValueError(f"EventType version must be >= 1, got {self.version}")

    @property
    def full_type(self) -> str:
        return f"{self.prefix}/{self.name}/{self.version}"

    def __str__(self) -> str:
        return self.full_type
