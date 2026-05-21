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
from datetime import datetime
from typing import Any

from azure.eventhub import EventData
try:
    from cloudevents.http import CloudEvent
except ImportError:  # pragma: no cover - older cloudevents SDKs only expose v1
    from cloudevents.v1.http import CloudEvent

_CE_PREFIX = "cloudEvents:"


def _encode_application_property(value: Any) -> str:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, bytes):
        return value.decode("utf-8")
    return str(value)


def _decode_application_property(value: Any) -> Any:
    if isinstance(value, bytes):
        return value.decode("utf-8")
    return value


def _restore_attribute(attr_name: str, value: Any) -> Any:
    if attr_name == "time" and isinstance(value, str):
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    return value


def _set_application_properties(event_data: EventData, properties: dict[str, Any]) -> None:
    if hasattr(event_data, "application_properties"):
        event_data.application_properties = properties
    else:  # pragma: no cover - current azure-eventhub exposes .properties
        event_data.properties = properties


def to_azure_event_data(ce: CloudEvent) -> EventData:
    """
    Encode a CloudEvent as an Azure EventData using AMQP binary content mode.

    Body   = JSON bytes of ce.data
    Properties = cloudEvents:* application properties for each CE attribute
    """
    body: bytes = json.dumps(ce.data).encode("utf-8")
    event_data = EventData(body=body)
    event_data.content_type = "application/json; charset=utf-8"

    app_props: dict[str, Any] = {}
    for attr, value in ce.get_attributes().items():
        if value is not None:
            app_props[f"{_CE_PREFIX}{attr}"] = _encode_application_property(value)

    _set_application_properties(event_data, app_props)
    event_data.message_id = ce["id"]
    return event_data


def from_azure_event_data(ed: EventData) -> dict:
    """
    Decode an Azure EventData back into a dict with 'attributes' and 'data'.
    Mirrors the subscriber decode path.
    """
    props = getattr(ed, "application_properties", None)
    if props is None:
        props = ed.properties or {}
    attributes: dict[str, Any] = {}

    for key, value in props.items():
        key_str = key.decode("utf-8") if isinstance(key, bytes) else str(key)
        if key_str.startswith(_CE_PREFIX):
            attr_name = key_str[len(_CE_PREFIX):]
            attributes[attr_name] = _restore_attribute(attr_name, _decode_application_property(value))

    body = ed.body_as_str()
    data = json.loads(body) if body else {}

    return {"attributes": attributes, "data": data}
