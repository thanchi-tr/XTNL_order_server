"""Non-blocking process logging (chaos F4; src/observability/logs.py). No network.

Live 2026-12-31: the root's stderr handler wrote synchronously on the event loop and on the lease-keeper thread to a
pipe the PowerShell supervisor drains; when the pipe stalled, so did the caller. Now one QueueHandler sits in front
of the real handlers; the JSON lines are unchanged."""
from __future__ import annotations

import io
import json
import logging
import threading
import time
from collections.abc import Iterator

import pytest

from src.observability import logs as L

pytestmark = pytest.mark.real_nonblocking_logging     # tests/conftest.py: configure_logging may install the queue here


_STALLED: list["Stalled"] = []
"""Every Stalled handler of the running test: the fixture releases them before it stops the listener, so a failed
assertion ahead of `go.set()` fails the test instead of hanging the join in `uninstall_nonblocking` (final review)."""


class Stalled(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.go = threading.Event()
        self.entered = threading.Event()
        self.got: list[str] = []
        _STALLED.append(self)

    def emit(self, record: logging.LogRecord) -> None:
        self.entered.set()
        self.go.wait(30.0)                  # bounded: a test that never releases it still ends
        self.got.append(record.getMessage())


@pytest.fixture
def target() -> Iterator[logging.Logger]:
    logger = logging.getLogger("xtnl.test.nonblocking")
    logger.propagate = False
    logger.setLevel(logging.DEBUG)
    saved = L.process_fields()
    try:
        yield logger
    finally:
        for stalled in _STALLED:
            stalled.go.set()
        _STALLED.clear()
        L.uninstall_nonblocking()
        for h in list(logger.handlers):
            logger.removeHandler(h)
        L.set_process_fields(node=saved["node"] or "", epoch=saved["epoch"], clear_epoch=saved["epoch"] is None)


def test_a_stalled_handler_never_blocks_the_caller_and_nothing_is_dropped(target: logging.Logger) -> None:
    stalled = Stalled()
    target.addHandler(stalled)
    L.install_nonblocking(target)
    assert target.handlers and all(isinstance(h, L.NonBlockingHandler) for h in target.handlers)
    started = time.monotonic()
    for i in range(200):
        target.warning("line %d", i)
    assert time.monotonic() - started < 0.5                  # the caller (event loop / keeper) never waited
    assert stalled.entered.wait(1.0)
    assert L.drain_logging(0.2) is False                     # bounded: the stalled pipe holds the listener only
    stalled.go.set()
    assert L.drain_logging(2.0) is True
    assert stalled.got == [f"line {i}" for i in range(200)]


def test_json_lines_are_unchanged_and_take_the_context_at_the_call(target: logging.Logger) -> None:
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    target.addHandler(handler)
    L.configure_logging("DEBUG", target, fmt="json", node="node-a", nonblocking=True)
    L.set_process_fields(epoch="4711")
    with L.log_context(client_order_id="C-1", seq_id=7):
        target.info("in %s", "context")
    L.clear_epoch_if("4711")                                 # changed before the listener writes: the call's value
    try:
        raise RuntimeError("GET https://api.example/s?token=TOK-SECRET")
    except RuntimeError:
        target.exception("call failed")
    assert L.drain_logging(2.0)
    first, second = (json.loads(x) for x in stream.getvalue().splitlines())
    assert first["msg"] == "in context" and first["epoch"] == "4711" and first["node"] == "node-a"
    assert first["client_order_id"] == "C-1" and first["seq_id"] == 7
    assert second["epoch"] is None and "RuntimeError" in str(second["exc"]) and "TOK-SECRET" not in str(second)
    assert set(first) == {"ts", "level", "logger", "msg", "epoch", "node", "client_order_id", "seq_id"}


def test_a_queued_exception_record_holds_its_text_not_the_traceback() -> None:
    """Final review (chaos rounds): while the pipe is stalled a queued record must not keep the traceback, its
    frames and their locals alive; the text is formatted on the caller's thread, as the synchronous handler did."""
    import queue as _queue
    handler = L.NonBlockingHandler(_queue.SimpleQueue())
    try:
        raise ValueError("boom")
    except ValueError:
        import sys as _sys
        record = logging.LogRecord("x", logging.ERROR, __file__, 1, "failed %s", ("here",), _sys.exc_info())
    out = handler.prepare(record)
    assert out.exc_info is None and out.exc_text is not None and "ValueError: boom" in out.exc_text
    assert out.getMessage() == "failed here"


def test_install_is_idempotent_and_picks_up_a_new_handler(target: logging.Logger) -> None:
    a, b = io.StringIO(), io.StringIO()
    target.addHandler(logging.StreamHandler(a))
    L.install_nonblocking(target)
    target.addHandler(logging.StreamHandler(b))
    L.configure_logging("INFO", target, fmt="text", nonblocking=True)   # moves b behind the queue too
    assert len(target.handlers) == 1
    target.warning("once")
    assert L.drain_logging(2.0)
    assert a.getvalue().count("once") == 1 and b.getvalue().count("once") == 1


def test_the_hard_exit_line_waits_for_the_queue_but_never_past_its_bound(target: logging.Logger,
                                                                          monkeypatch: pytest.MonkeyPatch) -> None:
    """hard_exit logs CRITICAL on src.runtime.exits just before os._exit: that call drains the queue first, at most
    DRAIN_AT_EXIT_S (1 s < the 2 s backstop) even when the pipe is stalled."""
    stalled = Stalled()
    target.addHandler(stalled)
    L.install_nonblocking(target)
    monkeypatch.setattr(L, "DRAIN_AT_EXIT_S", 0.3)
    exits_like = logging.LogRecord("src.runtime.exits", logging.CRITICAL, __file__, 0, "HARD EXIT: %s", ("x",), None)
    handler = target.handlers[0]
    started = time.monotonic()
    handler.handle(exits_like)
    took = time.monotonic() - started
    assert 0.25 <= took < 1.0                                # waited, bounded
    stalled.go.set()
    ok = logging.LogRecord("src.runtime.exits", logging.CRITICAL, __file__, 0, "HARD EXIT: y", None, None)
    handler.handle(ok)                                       # a draining pipe: everything written before it returns
    assert stalled.got[-1] == "HARD EXIT: y"
    other = logging.LogRecord("src.runtime.supervisor", logging.CRITICAL, __file__, 0, "loud", None, None)
    stalled.go.clear()
    started = time.monotonic()
    handler.handle(other)                                    # any other CRITICAL never waits
    assert time.monotonic() - started < 0.2
    stalled.go.set()


def test_only_the_engine_root_asks_for_the_queue(target: logging.Logger, monkeypatch: pytest.MonkeyPatch) -> None:
    """Off unless asked (the dashboard, the dead-man receiver and the live view are unchanged); the engine's
    `src.main.configure_logging` asks for it on the process root, never on an injected logger."""
    target.addHandler(logging.StreamHandler(io.StringIO()))
    L.configure_logging("INFO", target, fmt="json")
    assert not L.nonblocking_installed()
    assert not any(isinstance(h, L.NonBlockingHandler) for h in target.handlers)
    from src import main as entry
    asked: list[object] = []

    def fake(level: str, root: logging.Logger | None = None, **kw: object) -> str:
        asked.append(kw.get("nonblocking"))
        return "text"
    monkeypatch.setattr(entry, "_configure_logging", fake)
    entry.configure_logging("INFO")
    entry.configure_logging("INFO", root=target)
    assert asked == [True, False]


class Capture(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.got: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.got.append(record.getMessage())


class Gate(logging.Filter):
    """Holds the record "gate" (on the keeper listener thread, outside any handler lock) until `go` is set."""

    def __init__(self) -> None:
        super().__init__()
        self.go = threading.Event()
        self.held = threading.Event()

    def filter(self, record: logging.LogRecord) -> bool:
        if record.getMessage() == "gate":
            self.held.set()
            self.go.wait(5.0)
        return True


@pytest.fixture
def engine_root() -> Iterator[Capture]:
    """The engine's set-up: the root's handler behind the process-wide queue, the keeper loggers on their own
    queues forwarding into it (`decouple_keeper_logging`)."""
    from src.runtime import lease as lease_mod
    root = logging.getLogger()
    saved_handlers, saved_level = list(root.handlers), root.level
    for h in saved_handlers:
        root.removeHandler(h)
    capture = Capture()
    root.addHandler(capture)
    root.setLevel(logging.DEBUG)
    L.install_nonblocking(root)
    lease_mod.decouple_keeper_logging()
    try:
        yield capture
    finally:
        lease_mod.restore_keeper_logging()
        L.uninstall_nonblocking()
        root.removeHandler(capture)
        for h in saved_handlers:
            root.addHandler(h)
        root.setLevel(saved_level)


def test_the_hard_exit_drain_releases_the_handler_lock_so_the_keepers_last_line_is_written(
        engine_root: Capture) -> None:
    """Review F4-drain-lock: the drain ran inside `Handler.handle`, under the root queue handler's lock; the keeper and
    etcd listeners forward their records through `callHandlers` into that same handler, so they waited on the lock,
    the drain always took its whole 1 s and the keeper's last line before a fence was lost. Now the drain runs after
    the lock is released: the keeper's line is written before the hard-exit call returns, at once."""
    root_handler = next(h for h in logging.getLogger().handlers if isinstance(h, L.NonBlockingHandler))
    gate = Gate()
    root_handler.addFilter(gate)
    try:
        logging.getLogger("src.runtime.lease").warning("gate")            # holds the keeper listener (no lock held)
        assert gate.held.wait(1.0)
        logging.getLogger("src.runtime.lease").error("fence: lease not renewed for 12.0 s")   # queued behind it
        logging.getLogger("src.runtime.etcd").warning("etcd keepalive failed")
        threading.Timer(0.05, gate.go.set).start()                        # released while the hard exit drains
        started = time.monotonic()
        logging.getLogger("src.runtime.exits").critical("HARD EXIT: %s", "fence")
        took = time.monotonic() - started
        got = list(engine_root.got)
    finally:
        gate.go.set()
        root_handler.removeFilter(gate)
    assert "fence: lease not renewed for 12.0 s" in got and "etcd keepalive failed" in got
    assert "HARD EXIT: fence" in got
    assert took < 0.5, f"the hard-exit drain waited {took:.2f} s on the handler lock"
