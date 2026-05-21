"""
Python port of EventSubject from im-practices/cloud-events.
src/Mktp.Messaging.Events/EventSubject.cs
"""
from __future__ import annotations
from dataclasses import dataclass


@dataclass(frozen=True)
class EventSubject:
    """
    Represents the CloudEvent 'subject' attribute.

    Example:
        EventSubject('person', 'abc123') -> 'person/abc123'
    """
    subject_type: str
    subject_id: str

    def __str__(self) -> str:
        return f"{self.subject_type}/{self.subject_id}"
