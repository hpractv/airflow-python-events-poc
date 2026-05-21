"""
Python port of IIntegrationEvent from im-practices/cloud-events.
src/Mktp.Messaging.Events/IIntegrationEvent.cs
"""
from __future__ import annotations
from typing import Protocol, runtime_checkable
from datetime import datetime


@runtime_checkable
class IntegrationEvent(Protocol):
    """Mirrors IIntegrationEvent — each domain event must implement this protocol."""

    def event_id(self) -> str:
        """Unique UUID for this event instance."""
        ...

    def event_type(self) -> str:
        """Full type string e.g. 'io.mktp/population/person-added/1'."""
        ...

    def event_subject(self) -> str:
        """Subject string e.g. 'person/abc123'."""
        ...

    def event_time(self) -> datetime:
        """UTC timestamp for the event."""
        ...

    def data(self) -> dict:
        """Domain payload dict; serialised into CloudEvent data field."""
        ...
