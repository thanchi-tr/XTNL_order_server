"""Shared fixtures for the whole suite.

The Oversee stop rule is a process-wide setting (`XTNL_OVERSEE_STOP_AT_ENTRY`, plan S38f): off by default, the exact
pre-S07 rule. Every test starts with it off and gets it reset afterwards; a test of the S07 / PR1 kind rules asks for
`stop_at_entry_on` (or marks its module with `pytest.mark.usefixtures("stop_at_entry_on")`).

Non-blocking logging (chaos F4) is process-wide: `configure_logging(..., nonblocking=True)`, which `src.main.main` asks
for on the real root, would leave its queue handler on the pytest process's root and make a later
`install_nonblocking` fail ("already installed") depending on the test order. So, unless a test is marked
`real_nonblocking_logging`, a call that comes from `configure_logging` installs nothing; a test that calls
`install_nonblocking` itself asked for it explicitly and undoes it (`uninstall_nonblocking`).
"""
from __future__ import annotations

import logging
import sys
from collections.abc import Iterator

import pytest

from src.observability import logs as _logs
from src.oversee import risk

_REAL_INSTALL = _logs.install_nonblocking
_CONFIGURE_CODE = _logs.configure_logging.__code__


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line("markers", "real_nonblocking_logging: configure_logging(nonblocking=True) really installs "
                                       "the process-wide log queue in this test (it must uninstall it)")


@pytest.fixture(autouse=True)
def _no_implicit_log_queue(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    if request.node.get_closest_marker("real_nonblocking_logging") is not None:
        return

    def install(target: logging.Logger | None = None) -> None:
        if sys._getframe(1).f_code is _CONFIGURE_CODE:
            return                              # implicit (an entrypoint's configure_logging): nothing installed
        _REAL_INSTALL(target)
    monkeypatch.setattr(_logs, "install_nonblocking", install)


@pytest.fixture(autouse=True)
def _stop_rule_default() -> Iterator[None]:
    before = risk.stop_at_entry()
    risk.set_stop_at_entry(False)
    try:
        yield
    finally:
        risk.set_stop_at_entry(before)


@pytest.fixture
def stop_at_entry_on(_stop_rule_default: None) -> Iterator[None]:
    """The S07 / PR1 Oversee stop rule (`XTNL_OVERSEE_STOP_AT_ENTRY=1`) for one test."""
    risk.set_stop_at_entry(True)
    yield
