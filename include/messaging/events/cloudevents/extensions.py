"""
CloudEvent extension helpers.
Mirrors StandardMktpExtensions from im-practices/cloud-events.
src/Mktp.Messaging.Events.Publisher.CloudEvents/IntegrationEventExtensions.cs
"""
from __future__ import annotations


def add_partition_key(attrs: dict, subject: str) -> dict:
    """Set 'partitionkey' extension attribute = subject (per ADR-33)."""
    attrs["partitionkey"] = subject
    return attrs


def add_traceparent(attrs: dict, traceparent: str) -> dict:
    """Set 'traceparent' W3C trace context extension."""
    attrs["traceparent"] = traceparent
    return attrs
