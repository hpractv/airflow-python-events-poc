"""
IntegrationEventRegistry — mirrors IntegrationEventTypeRegistry from im-practices/cloud-events.
src/Mktp.Messaging.Events/IntegrationEventTypeRegistry.cs (conceptual)
"""
from __future__ import annotations
import os
from dataclasses import dataclass, field


@dataclass
class IntegrationEventRegistry:
    """
    Holds default source and type prefix for the population bounded context.
    Reads from env vars if not explicitly provided.
    """
    default_event_source: str = field(
        default_factory=lambda: os.environ.get("DEFAULT_EVENT_SOURCE", "/poc-events")
    )
    default_type_prefix: str = field(
        default_factory=lambda: os.environ.get("DEFAULT_TYPE_PREFIX", "io.mktp/population")
    )
