"""Structured JSON logs (operations.md §9 Logs; IMPLEMENTATION_PLAN 5.6).

One JSON object per line:

    {"ts": "2026-11-13T09:15:02.123Z", "level": "WARNING", "logger": "src.pubsub.orchestrator",
     "msg": "...", "epoch": "4711", "node": "node-a", "client_order_id": "...", "seq_id": 123}

* `ts` (UTC, ms), `level`, `logger`, `msg` (the formatted message, URL / DSN redacted by the handler's
  `UrlRedactingFilter`), `epoch` and `node` are always present (`null` when unknown: a STANDBY has no epoch).
* `client_order_id`, `position_id`, `seq_id` and `account_id` are present when known, taken from (in order)
  the record itself (`logger.info(..., extra={...})` or an `EntityLogger`), then the task's log context
  (`log_context(...)`, a contextvar, so a coroutine and every synchronous call under it share it).
* `exc` / `stack` carry a formatted exception / stack (redacted like the message).

`node` is set once per process (`set_process_fields(node=...)`) and `epoch` by each leader term (cleared at
the end of the term). JSON is the default on Linux (the engine nodes, shipped off-node by the journald /
CloudWatch agent) and plain text elsewhere; `XTNL_LOG_FORMAT=json|text` overrides. Standard library only.

**Non-blocking** (chaos F4, operations.md §3 "off the event loop"): `configure_logging(..., nonblocking=True)`, as
the engine (`src.main`) calls it for the process root, moves the root's handlers (the stderr handler, a file handler if any) behind one `QueueHandler` on an unbounded
`SimpleQueue`, drained by a `QueueListener` thread. A log call on the event loop or on the lease-keeper thread
then never blocks on a stderr pipe that its reader has stopped draining; no line is dropped (§17: on the single PC
the log is the only channel). The message, the log context and the process fields are taken when the call is made
(on the caller's thread), so the JSON lines are unchanged. `drain_logging(timeout_s)` waits (bounded) until what is
queued has been written: at interpreter exit (1 s) and, before a hard exit, after the CRITICAL line of
`src.runtime.exits` is queued (1 s, below its 2 s backstop; in `NonBlockingHandler.handle`, with the handler lock
released, so the keeper and etcd listeners can still forward their last lines into the queue).
"""
from __future__ import annotations

import atexit
import contextlib
import contextvars
import json
import logging
import logging.handlers
import os
import queue
import sys
import threading
import time
from collections.abc import Iterator, Mapping, MutableMapping
from typing import Any, Final, Literal

from src.observability.redact import QUIET_HTTP_LOGGERS, UrlRedactingFilter

LOG_FORMAT_VAR: Final = "XTNL_LOG_FORMAT"
LogFormat = Literal["json", "text"]
CONTEXT_FIELDS: Final = ("client_order_id", "position_id", "seq_id", "account_id")
TEXT_FORMAT: Final = "%(asctime)s %(levelname)s %(name)s %(message)s"

_CONTEXT: contextvars.ContextVar[Mapping[str, object]] = contextvars.ContextVar("xtnl_log_context", default={})
_PROCESS: dict[str, str | None] = {"node": None, "epoch": None}


# ============================================================================================ fields
def set_process_fields(*, node: str | None = None, epoch: str | None = None, clear_epoch: bool = False) -> None:
    """Process-wide fields on every line: `node` (once at start-up) and `epoch` (per leader term)."""
    if node is not None:
        _PROCESS["node"] = node
    if epoch is not None:
        _PROCESS["epoch"] = epoch
    elif clear_epoch:
        _PROCESS["epoch"] = None


def clear_epoch_if(epoch: str) -> None:
    """End of a term: drop `epoch` unless a newer term already replaced it."""
    if _PROCESS.get("epoch") == epoch:
        _PROCESS["epoch"] = None


def process_fields() -> dict[str, str | None]:
    return dict(_PROCESS)


def _clean(fields: Mapping[str, object]) -> dict[str, object]:
    return {k: v for k, v in fields.items() if k in CONTEXT_FIELDS and v is not None and v != ""}


@contextlib.contextmanager
def log_context(**fields: object) -> Iterator[None]:
    """Bind entity fields (client_order_id, position_id, seq_id, account_id) to every line logged inside the
    block, by this coroutine and the synchronous code it calls. None values are ignored."""
    merged = {**_CONTEXT.get(), **_clean(fields)}
    token = _CONTEXT.set(merged)
    try:
        yield
    finally:
        _CONTEXT.reset(token)


def current_context() -> Mapping[str, object]:
    return _CONTEXT.get()


def entity_fields(item: object) -> dict[str, object]:
    """The log-context fields of a DTO (orders, positions, accounts, cash flows, ticks): whatever it carries.
    A seq_id of 0 (not stamped yet) is left out."""
    out: dict[str, object] = {}
    for name in ("client_order_id", "position_id", "account_id"):
        v = getattr(item, name, None)
        if isinstance(v, str) and v:
            out[name] = v
    if "position_id" not in out:
        linked = getattr(item, "linked_position_id", None)
        if isinstance(linked, str) and linked:
            out["position_id"] = linked
    seq = getattr(item, "seq_id", None)
    if isinstance(seq, int) and not isinstance(seq, bool) and seq > 0:
        out["seq_id"] = seq
    return out


class EntityLogger(logging.LoggerAdapter):  # type: ignore[type-arg]
    """LoggerAdapter carrying entity fields: `EntityLogger(log, client_order_id=..., seq_id=...).warning(...)`.
    A call's own `extra=` wins over the adapter's fields."""

    def __init__(self, logger: logging.Logger, **fields: object) -> None:
        super().__init__(logger, _clean(fields))

    def process(self, msg: Any, kwargs: MutableMapping[str, Any]) -> tuple[Any, MutableMapping[str, Any]]:
        extra = dict(self.extra or {})
        extra.update(kwargs.get("extra") or {})
        kwargs["extra"] = extra
        return msg, kwargs


# ============================================================================================ formatter
def _iso_ms(created: float) -> str:
    whole = int(created)
    ms = int((created - whole) * 1000)
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(whole)) + f".{ms:03d}Z"


class JsonFormatter(logging.Formatter):
    """One JSON object per record (see the module docstring). Never raises: an unserialisable value is
    written as its str()."""

    def format(self, record: logging.LogRecord) -> str:
        try:
            msg = record.getMessage()
        except Exception as exc:                     # a bad %-format must not lose the line
            msg = f"{record.msg!r} (format error: {type(exc).__name__})"
        proc = getattr(record, _PROCESS_ATTR, None)          # taken at the call when the record was queued
        if not isinstance(proc, dict):
            proc = _PROCESS
        out: dict[str, object] = {
            "ts": _iso_ms(record.created), "level": record.levelname, "logger": record.name, "msg": msg,
            "epoch": proc.get("epoch"), "node": proc.get("node")}
        ctx = _CONTEXT.get()
        for name in CONTEXT_FIELDS:
            v = getattr(record, name, None)
            if v is None:
                v = ctx.get(name)
            if v is not None and v != "":
                out[name] = v
        if record.exc_info and not record.exc_text:
            record.exc_text = self.formatException(record.exc_info)
        if record.exc_text:
            out["exc"] = record.exc_text
        if record.stack_info:
            out["stack"] = self.formatStack(record.stack_info)
        return json.dumps(out, default=str, ensure_ascii=False, separators=(",", ":"))


# ============================================================================================ set-up
def default_format(environ: Mapping[str, str] | None = None, platform: str | None = None) -> LogFormat:
    env = os.environ if environ is None else environ
    raw = (env.get(LOG_FORMAT_VAR) or "").strip().lower()
    if raw in ("json", "text"):
        return raw  # type: ignore[return-value]
    return "json" if (platform or sys.platform).startswith("linux") else "text"


def configure_logging(level: str, root: logging.Logger | None = None, *, fmt: LogFormat | None = None,
                      node: str | None = None, environ: Mapping[str, str] | None = None,
                      nonblocking: bool = False) -> LogFormat:
    """Root logging: one stderr handler (when none exists), JSON or text, every handler redacting URLs, the
    HTTP client loggers at WARNING. Returns the format in use. `nonblocking=True` puts the handlers behind the
    in-memory queue (module docstring; the engine, `src.main`, asks for it on the process root)."""
    chosen = fmt or default_format(environ)
    if root is None:
        logging.basicConfig(level=level.upper(), format=TEXT_FORMAT)
    target = root or logging.getLogger()
    target.setLevel(level.upper())
    if node is not None:
        set_process_fields(node=node)
    for name in QUIET_HTTP_LOGGERS:
        logging.getLogger(name).setLevel(logging.WARNING)
    for handler in _real_handlers(target):
        if not any(isinstance(f, UrlRedactingFilter) for f in handler.filters):
            handler.addFilter(UrlRedactingFilter())
        if chosen == "json":
            handler.setFormatter(JsonFormatter())
    if nonblocking:
        install_nonblocking(target)
    return chosen


# ============================================================================================ non-blocking
_PROCESS_ATTR: Final = "_xtnl_process"
DRAIN_AT_EXIT_S: Final = 1.0
"""The bounded wait for queued lines at interpreter exit and before a hard exit (below its 2 s backstop)."""
FLUSH_BEFORE_EXIT_LOGGERS: Final = frozenset({"src.runtime.exits"})
"""A CRITICAL record of these loggers (`hard_exit`'s line, written just before `os._exit`) waits for the queue."""


class _FlushMarker(logging.LogRecord):
    """Queued by `drain_logging`: the listener sets `done` when it reaches it (every earlier line was handled)."""

    def __init__(self) -> None:
        super().__init__("xtnl.logs.flush", logging.DEBUG, __file__, 0, "", None, None)
        self.done = threading.Event()


class SafeQueueListener(logging.handlers.QueueListener):
    """QueueListener whose thread survives a handler that raises (the line is lost, never the listener)."""

    def handle(self, record: logging.LogRecord) -> None:
        if isinstance(record, _FlushMarker):
            record.done.set()
            return
        try:
            super().handle(record)
        except Exception:        # noqa: BLE001 - a failing handler must never kill the listener thread
            pass


_EXC_FORMATTER = logging.Formatter()


class NonBlockingHandler(logging.handlers.QueueHandler):
    """Root handler: enqueue the record itself (same process; the real handlers format it, the JSON formatter keeps
    `exc`), with its message, log context and process fields taken now, on the caller's thread."""

    def prepare(self, record: logging.LogRecord) -> logging.LogRecord:
        try:
            msg = record.getMessage()
        except Exception:        # noqa: BLE001 - the formatter reports the bad %-format later
            pass
        else:
            record.msg, record.args = msg, None
        ctx = _CONTEXT.get()
        for name in CONTEXT_FIELDS:
            if getattr(record, name, None) is None and ctx.get(name) is not None:
                setattr(record, name, ctx[name])
        if not hasattr(record, _PROCESS_ATTR):
            setattr(record, _PROCESS_ATTR, dict(_PROCESS))
        if record.exc_info:
            # formatted now, as the synchronous handler did: a queued record must not keep the traceback, its frames
            # and their locals alive while the pipe is stalled (the formatters and UrlRedactingFilter use exc_text)
            if not record.exc_text:
                try:
                    record.exc_text = _EXC_FORMATTER.formatException(record.exc_info)
                except Exception:        # noqa: BLE001 - keep exc_info; the listener formats it then
                    return record
            record.exc_info = None
        return record

    def handle(self, record: logging.LogRecord) -> bool:
        """Enqueue (under this handler's lock), then, for the hard-exit line, drain with the lock released: the
        keeper / etcd listeners forward their queued lines through `callHandlers` into this same handler, and
        would wait on its lock for the whole drain (the keeper's last line before a fence lost)."""
        rv = super().handle(record)                 # the lock is released when it returns
        if rv and record.levelno >= logging.CRITICAL and record.name in FLUSH_BEFORE_EXIT_LOGGERS:
            drain_logging(DRAIN_AT_EXIT_S)
        return rv


_QUEUE_LOCK = threading.Lock()
_Installed = tuple[logging.Logger, NonBlockingHandler, SafeQueueListener, queue.SimpleQueue[logging.LogRecord]]
_installed: _Installed | None = None


def _real_handlers(target: logging.Logger) -> list[logging.Handler]:
    """The handlers that write: the target's own, plus those behind its queue when it is installed."""
    current = _installed
    own = [h for h in target.handlers if not isinstance(h, NonBlockingHandler)]
    if current is not None and current[0] is target:
        own += [h for h in current[2].handlers if h not in own]
    return own


def install_nonblocking(target: logging.Logger | None = None) -> None:
    """Move `target`'s (default: the root's) handlers behind one QueueHandler + listener thread. Idempotent: a
    handler added to the logger since is moved behind the queue too. Process-wide (one queue)."""
    global _installed
    logger = target or logging.getLogger()
    with _QUEUE_LOCK:
        if _installed is not None and _installed[0] is not logger:
            raise RuntimeError("non-blocking logging is already installed on another logger")
        handlers = tuple(_real_handlers(logger))
        if _installed is None:
            q: queue.SimpleQueue[logging.LogRecord] = queue.SimpleQueue()
            listener = SafeQueueListener(q, *handlers, respect_handler_level=True)
            handler = NonBlockingHandler(q)
            listener.start()
            _installed = (logger, handler, listener, q)
        else:
            _, handler, listener, _ = _installed
            listener.handlers = handlers
        if handler not in logger.handlers:
            logger.addHandler(handler)          # first: a line logged meanwhile is written twice, never lost
        for h in handlers:
            logger.removeHandler(h)


def uninstall_nonblocking() -> None:
    """Undo `install_nonblocking` (tests): the handlers back on the logger, what is queued written first."""
    global _installed
    with _QUEUE_LOCK:
        current, _installed = _installed, None
    if current is None:
        return
    logger, handler, listener, _ = current
    logger.removeHandler(handler)
    listener.stop()
    for h in listener.handlers:
        logger.addHandler(h)


def nonblocking_installed() -> bool:
    return _installed is not None


_upstream: list[tuple[queue.SimpleQueue[logging.LogRecord], SafeQueueListener]] = []
"""Queues that feed the root's handlers from their own listener (the lease keeper's, `decouple_keeper_logging`):
drained first, so their lines reach the root queue before its own marker."""


def register_upstream(q: queue.SimpleQueue[logging.LogRecord], listener: SafeQueueListener) -> None:
    with _QUEUE_LOCK:
        if all(u[0] is not q for u in _upstream):
            _upstream.append((q, listener))


def unregister_upstream(q: queue.SimpleQueue[logging.LogRecord]) -> None:
    with _QUEUE_LOCK:
        _upstream[:] = [u for u in _upstream if u[0] is not q]


def _wait_marker(q: queue.SimpleQueue[logging.LogRecord], listener: SafeQueueListener, deadline: float) -> bool:
    if threading.current_thread() is getattr(listener, "_thread", None):
        return False                            # on the listener itself: it cannot reach the marker while waiting
    marker = _FlushMarker()
    q.put_nowait(marker)
    return marker.done.wait(max(0.0, deadline - time.monotonic()))


def drain_logging(timeout_s: float = DRAIN_AT_EXIT_S) -> bool:
    """Wait at most `timeout_s` in all until every line queued before this call has been handled (the upstream
    queues first, then the root queue); True when it was. Never blocks longer (a stalled stderr pipe holds a
    listener, not the caller). No queue: True at once."""
    deadline = time.monotonic() + max(0.0, timeout_s)
    ok = True
    for q, listener in list(_upstream):
        ok = _wait_marker(q, listener, deadline) and ok
    current = _installed
    if current is not None:
        ok = _wait_marker(current[3], current[2], deadline) and ok
    return ok


atexit.register(drain_logging, DRAIN_AT_EXIT_S)


__all__ = ["CONTEXT_FIELDS", "DRAIN_AT_EXIT_S", "EntityLogger", "JsonFormatter", "LOG_FORMAT_VAR", "LogFormat",
           "NonBlockingHandler", "SafeQueueListener", "clear_epoch_if", "configure_logging", "current_context",
           "default_format", "drain_logging", "entity_fields", "install_nonblocking", "log_context",
           "nonblocking_installed", "process_fields", "register_upstream", "set_process_fields",
           "uninstall_nonblocking", "unregister_upstream"]
