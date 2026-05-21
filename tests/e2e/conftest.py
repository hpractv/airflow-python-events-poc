import os
import pytest


def pytest_configure(config):
    config.addinivalue_line("markers", "e2e: requires full compose stack (set RUN_E2E_TESTS=1)")


def pytest_collection_modifyitems(config, items):
    if not os.environ.get("RUN_E2E_TESTS"):
        skip = pytest.mark.skip(reason="Set RUN_E2E_TESTS=1 to run e2e tests")
        for item in items:
            if "e2e" in item.keywords:
                item.add_marker(skip)
