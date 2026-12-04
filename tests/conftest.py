"""Select the opt-in DDK and DocSpec integration tests.

Tests marked ``ddk_integration`` run only with ``--ddk-integration`` (or a ``-m``
expression naming the marker) and only when every environment variable the
marker names is set. ``--ddk-integration`` alone runs just those tests.
"""

from __future__ import annotations

import os
import re

import pytest


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption("--ddk-integration", action="store_true", help="run the DDK and DocSpec integration tests")


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    integration_only = config.getoption("--ddk-integration")
    integration_requested = integration_only or re.search(r"\bddk_integration\b", config.getoption("markexpr"))

    def selected(item: pytest.Item) -> bool:
        integration = item.get_closest_marker("ddk_integration")
        if integration:
            return bool(integration_requested and all(os.environ.get(env) for env in integration.args))
        return not integration_only

    retained, deselected = [], []
    for item in items:
        (retained if selected(item) else deselected).append(item)
    if deselected:
        config.hook.pytest_deselected(items=deselected)
        items[:] = retained
