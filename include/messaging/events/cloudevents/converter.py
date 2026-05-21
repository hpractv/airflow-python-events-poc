"""
to_cloud_event() — Python port of IntegrationEventExtensions.ToCloudEvent().
src/Mktp.Messaging.Events.Publisher.CloudEvents/IntegrationEventExtensions.cs
"""
from __future__ import annotations
import os

try:
    from cloudevents.http import CloudEvent
except ImportError:  # pragma: no cover - older cloudevents SDKs only expose v1
    from cloudevents.v1.http import CloudEvent

from messaging.events.integration_event import IntegrationEvent
from messaging.events.cloudevents.extensions import add_partition_key


def to_cloud_event(
    event: IntegrationEvent,
    source: str | None = None,
) -> CloudEvent:
    """
    Convert an IntegrationEvent to a CloudEvent (structured JSON mode).

    Extension: partitionkey = subject  (per ADR-33 / StandardMktpExtensions)
    """
    resolved_source = source or os.environ.get("DEFAULT_EVENT_SOURCE", "/poc-events")

    attributes = {
        "specversion": "1.0",
        "id": event.event_id,
        "type": event.event_type,
        "source": resolved_source,
        "subject": event.event_subject,
        "time": event.event_time,
        "datacontenttype": "application/json",
    }
    add_partition_key(attributes, event.event_subject)

    return CloudEvent(attributes, event.data)
