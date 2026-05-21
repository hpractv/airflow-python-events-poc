"""
CloudEventTranslator — Python port of CloudEventTranslator.ToAzureEventData().
src/Mktp.Messaging.EventHubs.Publisher.CloudEvents/CloudEventTranslator.cs

AMQP binary binding per CloudEvents AMQP Protocol Binding v1.0.1:
https://github.com/cloudevents/spec/blob/v1.0.1/amqp-protocol-binding.md

Each CloudEvent attribute is mapped to an AMQP application-property prefixed
with 'cloudEvents:'. The body is the raw JSON payload bytes.
"""
from __future__ import annotations
import json
from typing import Any

from azure.eventhub import EventData
from cloudevents.v1.http import CloudEvent

_CE_PREFIX = "cloudEvents:"

_CE_ATTRIBUTES = (
    "specversion",
    "id",
    "type",
    "source",
    "subject",
    "time",
    "datacontenttype",
    "partitionkey",
    "traceparent",
)


def to_azure_event_data(ce: CloudEvent) -> EventData:
    """
    Encode a CloudEvent as an Azure EventData using AMQP binary content mode.

    Body   = JSON bytes of ce.data
    Properties = cloudEvents:* application properties for each CE attribute
    """
    body: bytes = json.dumps(ce.data).encode("utf-8")
    event_data = EventData(body=body)

    app_props: dict[str, Any] = {}
    for attr in _CE_ATTRIBUTES:
        value = ce.get(attr)
        if value is not None:
            app_props[f"{_CE_PREFIX}{attr}"] = str(value)

    event_data.properties = app_props
    event_data.message_id = ce["id"]
    return event_data


def from_azure_event_data(ed: EventData) -> dict:
    """
    Decode an Azure EventData back into a dict with 'attributes' and 'data'.
    Mirrors the subscriber decode path.
    """
    props = ed.properties or {}
    attributes: dict[str, str] = {}

    for key, value in props.items():
        key_str = key.decode("utf-8") if isinstance(key, bytes) else str(key)
        if key_str.startswith(_CE_PREFIX):
            attr_name = key_str[len(_CE_PREFIX):]
            attributes[attr_name] = value.decode("utf-8") if isinstance(value, bytes) else str(value)

    body = ed.body_as_str()
    data = json.loads(body) if body else {}

    return {"attributes": attributes, "data": data}
