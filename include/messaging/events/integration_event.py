"""
Python port of IIntegrationEvent from im-practices/cloud-events.
src/Mktp.Messaging.Events/IIntegrationEvent.cs
"""
from __future__ import annotations

from datetime import datetime
from typing import Any, Protocol, runtime_checkable


@runtime_checkable
class IntegrationEvent(Protocol):
    """Mirrors IIntegrationEvent — each domain event exposes these properties."""

    @property
    def event_id(self) -> str: ...

    @property
    def event_type(self) -> str: ...

    @property
    def event_subject(self) -> str: ...

    @property
    def event_time(self) -> datetime: ...

    @property
    def data(self) -> dict[str, Any]: ...
