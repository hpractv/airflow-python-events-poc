from messaging.events.registry import IntegrationEventRegistry


def test_registry_defaults(monkeypatch):
    monkeypatch.delenv("DEFAULT_EVENT_SOURCE", raising=False)
    monkeypatch.delenv("DEFAULT_TYPE_PREFIX", raising=False)

    registry = IntegrationEventRegistry()

    assert registry.default_event_source == "/poc-events"
    assert registry.default_type_prefix == "io.mktp/population"


def test_registry_reads_env(monkeypatch):
    monkeypatch.setenv("DEFAULT_EVENT_SOURCE", "/custom-events")
    monkeypatch.setenv("DEFAULT_TYPE_PREFIX", "io.mktp/custom")

    registry = IntegrationEventRegistry()

    assert registry.default_event_source == "/custom-events"
    assert registry.default_type_prefix == "io.mktp/custom"
