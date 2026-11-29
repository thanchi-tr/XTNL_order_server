"""EngineSession.flag: partial_session is logged, not paged (owner request 2026-11-30: too much rubbish email).

The sweep's catch-up pass writes the committed HIGH sod_partial_session outbox row keyed (account, trading_day)
(oversee-rules.md §2 Day roll; IMPLEMENTATION_PLAN K13), so the LEADER_INIT flag must not page a second HIGH alert.
Every other flag code keeps paging "flag:<code>" HIGH.
"""
from __future__ import annotations

import logging
from typing import Any

import pytest

from src.runtime.session import EngineSession


class _Stub:
    def __init__(self) -> None:
        self.pages: list[tuple[str, str, str]] = []

    def page(self, severity: str, title: str, body: str) -> None:
        self.pages.append((severity, title, body))


def _flag(stub: _Stub, code: str, detail: str) -> None:
    fn: Any = EngineSession.flag
    fn(stub, code, detail)


def test_partial_session_flag_pages_nothing_and_logs_a_warning(caplog: pytest.LogCaptureFixture) -> None:
    stub = _Stub()
    with caplog.at_level(logging.WARNING, logger="src.runtime.session"):
        _flag(stub, "partial_session", "trading_day=2026-11-30 accounts=1")
    assert stub.pages == []
    msgs = [r for r in caplog.records if r.name == "src.runtime.session" and r.levelno == logging.WARNING]
    assert len(msgs) == 1
    text = msgs[0].getMessage()
    assert "partial_session" in text and "trading_day=2026-11-30 accounts=1" in text
    assert "sod_partial_session outbox row" in text


def test_other_flag_codes_still_page_high() -> None:
    stub = _Stub()
    _flag(stub, "calendar_mismatch", "stonex:EURUSD")
    assert stub.pages == [("high", "flag:calendar_mismatch", "stonex:EURUSD")]
