"""LeaseKeeper: the etcd leader lease, self-fencing and the role deadlines, in a dedicated thread
(operations.md §2, §3, §4).

* Campaign: grant a lease (TTL 15 s), then a txn `create_revision(/xtnl/leader) == 0 -> put with lease`.
  The epoch is (etcd cluster_id, revision of that txn), the fencing token bumped in PostgreSQL.
* Renew every 1 s; a failed keepalive is retried at once (the client fails over to the next endpoint).
* `lease_deadline` = monotonic send time of the last acknowledged keepalive + granted TTL - margin.
  The default margin is TTL - fence (3 s), so `lease_valid()` turns False exactly when the fence fires.
* Fence: 12 s after the send time of the last acknowledged keepalive, or at once when etcd reports the
  lease gone, the keeper calls the fence function (production: `os._exit`, see `exits.py`).
  Never before 12 s: a transient etcd outage (an election takes <= 2 x 2.5 s, endpoint failover
  <= 2 s) fits in the 11 s budget fence - renew interval.
* Deadlines: LEADER_INIT must reach LEADER within 120 s and DRAINING must finish within 10 s; on expiry
  the keeper revokes the lease and exits (`init_failed` / `abdicate`), independently of the event loop.
* Ordering checked at construction: watchdog 3 s < fence 12 s < TTL 15 s.
* **Suspend** (round 14, plan S38g): the keeper's own thread never sleeps more than 0.25 s, so a gap of more than
  `SUSPEND_GAP_S` (5 s) between two of its iterations means the process did not run (a Windows sleep keeps
  `time.monotonic()` counting, so on wake the last keepalive looks 12 s old). Such a gap alone cannot tell an OS
  suspend from a stalled process (a GIL hog, a VM pause, swap thrashing, a wall-clock step), so the keeper confirms
  it with `suspend_clock` (round 14 review): a pair of clocks of which one counts the time the machine slept and the
  other leaves it out (`system_suspend_clock`: Windows `GetTickCount64` and `QueryUnbiasedInterruptTime`, Linux
  `CLOCK_BOOTTIME` and `CLOCK_MONOTONIC`). Only when the first moved more than `SUSPEND_GAP_S` further than the second
  between two iterations is a fence in that iteration a **sleep fence**: its reason says so and
  `on_suspended_fence(slept_s)` runs first (bound by `build_engine` to `src/runtime/sleeplog.py::SleepFenceLog.record`,
  a node-local file), so the restart that follows is known for what it is (left out of the ARM's unclean-restart
  count). Any other long gap is a stall: the fence names it (`process stalled N s`) and is an ordinary fence, so a
  loop of stalls still reaches the FAILED restart budget. With no suspend clock (none passed, an unknown platform, a
  failed read) every fence is ordinary. The fence itself is unchanged (still at once, still the same exit code).
* **Exit before I/O** (live review 2026-11-25, §3 "hard-exits the engine (os._exit)"): a fence arms a backstop
  (`os._exit` with the fence's exit code after `FENCE_BACKSTOP_S`, 12 s + 2 s < TTL 15 s) before the sleep-fence
  hook and the fence function run, so a hook or a log write blocked on a stalled stderr pipe can never keep a
  lease-less ex-leader alive; the fence function itself logs the reason (`hard_exit`). The keeper's loggers (this
  module and the etcd client's, which logs every failed try on this thread) go through unbounded in-memory queues
  (`decouple_keeper_logging`, installed by `start()`), and in the engine the whole process logs through one more
  (`src.observability.logs.install_nonblocking`): a stalled handler never blocks the keeper thread or the event
  loop, and no line is dropped (§17: the log is the only channel on the single PC).
* **Fence deadline thread** (chaos F4, live 2026-12-31: fences at 12-58 s while a host stall held the keeper in an
  etcd call or a log write): `start()` also runs `lease-fence-deadline`, woken at `last_ack_send + fence_after_s`
  (re-armed by every acknowledged keepalive, released by `release()`); under the lock it re-checks that the same
  lease is held, that no newer ack arrived and that no fence ran, then fences through the same idempotent path. A
  keeper thread stuck in a call therefore fences at 12.0 s, and an ack arriving after the fence never revives the
  lease. After every keepalive `tick()` reads the gap / suspend clocks again, so a freeze or a sleep during the
  call is named by the fence that follows (`process stalled N s` / a sleep fence).
* **Single-PC loop watchdog** (`enable_loop_watchdog`, only with `XTNL_SINGLE_PC=1`; on AWS systemd
  `WatchdogSec=3` covers it, operations.md §17 deviation): while the lease is held, an event loop silent for more
  than `LOOP_STALL_EXIT_S` (10 s < fence 12 s) is hard-exited through the fence path (`watchdog: event loop
  stalled N s`, exit 79): a frozen loop with a live keeper cannot keep the lease. A keeper iteration gap above
  `SUSPEND_GAP_S` re-bases the beat (the whole process stalled or slept: not a loop death).

`tick()` performs one keeper iteration and is what the thread loops over; tests drive it directly
with a fake monotonic clock and a fake EtcdClient.
"""
from __future__ import annotations

import ctypes
import logging
import logging.handlers
import os
import queue
import sys
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Final, Literal

from src.db.epoch import Epoch
from src.observability.logs import NonBlockingHandler, SafeQueueListener, register_upstream, unregister_upstream
from src.runtime.etcd import LEADER_KEY, EtcdClient, EtcdError, KeyValue
from src.runtime.exits import ExitFn, exit_code, hard_exit

log = logging.getLogger(__name__)

DeadlineReason = Literal["init_failed", "abdicate"]
ETCD_ELECTION_WORST_S: Final = 2 * 2.5
ENDPOINT_FAILOVER_S: Final = 2.0
SUSPEND_GAP_S: Final = 5.0
"""A gap between two keeper iterations above this means the process did not run; a suspend only when the suspend
clock confirms it (round 14)."""
FENCE_BACKSTOP_S: Final = 2.0
"""A fence whose exit has not happened this long after it was armed is forced by `os._exit` (12 s + 2 s < TTL 15 s)."""
LOOP_STALL_EXIT_S: Final = 10.0
"""Single PC only (`enable_loop_watchdog`): a leader whose event loop has not beaten for longer than this is
hard-exited by the keeper (`watchdog`, exit code 79); the stand-in for systemd `WatchdogSec=3`, below the 12 s
fence (operations.md §17)."""
FENCE_WATCH_POLL_S: Final = 0.25
"""The fence-deadline thread re-reads its clock at least this often (a Windows wait may not count a sleep)."""

SuspendClock = Callable[[], tuple[float, float]]
"""Seconds on (a clock that keeps counting while the machine sleeps, a clock that stops while it sleeps)."""


def system_suspend_clock() -> SuspendClock | None:
    """The platform's suspend clock pair (module docstring), or None when the platform has none or it cannot be
    read now (every fence is then ordinary)."""
    read: SuspendClock
    if sys.platform == "win32":
        try:
            kernel32 = ctypes.windll.kernel32
            ticks = kernel32.GetTickCount64
            ticks.restype = ctypes.c_ulonglong
            unbiased = kernel32.QueryUnbiasedInterruptTime
        except (AttributeError, OSError):
            return None

        def read() -> tuple[float, float]:
            awake = ctypes.c_ulonglong(0)
            if not unbiased(ctypes.byref(awake)):
                raise OSError("QueryUnbiasedInterruptTime failed")
            return int(ticks()) / 1000.0, awake.value / 1e7        # ms counting sleep, 100 ns units leaving it out
    else:
        boottime = getattr(time, "CLOCK_BOOTTIME", None)
        if boottime is None:
            return None

        def read() -> tuple[float, float]:
            return time.clock_gettime(boottime), time.clock_gettime(time.CLOCK_MONOTONIC)
    try:
        read()
    except Exception:
        return None
    return read


def _exit_now(reason: str) -> None:
    """The production fence backstop: no logging, no stderr, no flush (nothing that can block)."""
    os._exit(exit_code(reason))


class _KeepRecordHandler(NonBlockingHandler):
    """Enqueue the record itself (same process): the real handlers format it, the JSON formatter keeps `exc`; the
    message, log context and process fields are taken on the keeper thread (`NonBlockingHandler.prepare`)."""


class _ForwardToParents(logging.Handler):
    """On the listener thread: hand a keeper record to the handlers it would have reached by propagation."""

    def __init__(self, logger: logging.Logger) -> None:
        super().__init__()
        self._logger = logger

    def emit(self, record: logging.LogRecord) -> None:
        parent = self._logger.parent
        if parent is not None:
            parent.callHandlers(record)


KEEPER_LOGGERS: Final = (__name__, "src.runtime.etcd")
"""The loggers called on the keeper thread: this module and its etcd client (`HttpEtcdClient._post` warns on every
failed try). Both are queued, so neither can block the keeper on a stalled handler."""
_LOG_QUEUE_LOCK = threading.Lock()
_log_queue: list[tuple[logging.Logger, logging.Handler, SafeQueueListener,
                       queue.SimpleQueue[logging.LogRecord]]] = []


def decouple_keeper_logging() -> None:
    """Route the keeper thread's loggers (`KEEPER_LOGGERS`) through unbounded in-memory queues drained by listener
    threads into the handlers they would have reached (the root handler: in the engine the process-wide
    non-blocking queue of `src.observability.logs`, else the stderr handler with its URL-redacting filter and JSON
    formatter), so a log call on the keeper thread never blocks on a stalled stderr pipe, even before or without
    the root queue. Nothing is dropped (operations.md §17). Idempotent, process-wide; `start()` calls it."""
    with _LOG_QUEUE_LOCK:
        if _log_queue:
            return
        for name in KEEPER_LOGGERS:
            logger = logging.getLogger(name)
            q: queue.SimpleQueue[logging.LogRecord] = queue.SimpleQueue()
            handler = _KeepRecordHandler(q)
            listener = SafeQueueListener(q, _ForwardToParents(logger), respect_handler_level=True)
            listener.start()
            register_upstream(q, listener)          # drained before the root queue (exit, hard exit)
            logger.addHandler(handler)
            logger.propagate = False
            _log_queue.append((logger, handler, listener, q))


def restore_keeper_logging() -> None:
    """Undo `decouple_keeper_logging` (tests): direct propagation again, the queued records delivered first."""
    with _LOG_QUEUE_LOCK:
        entries = list(_log_queue)
        _log_queue.clear()
    for logger, handler, listener, q in entries:
        logger.removeHandler(handler)
        logger.propagate = True
        listener.stop()
        unregister_upstream(q)


@dataclass(frozen=True)
class LeaseTimings:
    ttl_s: int = 15
    renew_interval_s: float = 1.0
    fence_after_s: float = 12.0
    watchdog_s: float = 3.0
    margin_s: float | None = None          # None -> ttl - fence_after
    leader_init_deadline_s: float = 120.0
    draining_deadline_s: float = 10.0
    request_timeout_s: float = 2.0         # total budget of one etcd call (all endpoints)
    retry_pause_s: float = 0.05            # pause between immediate keepalive retries

    def __post_init__(self) -> None:
        if not self.watchdog_s < self.fence_after_s < self.ttl_s:
            raise ValueError("ordering violated: watchdog < fence < TTL required (operations.md §3)")
        if self.renew_interval_s >= self.watchdog_s:
            raise ValueError("renew interval must be shorter than the watchdog")
        if self.fence_after_s - self.renew_interval_s <= ETCD_ELECTION_WORST_S + ENDPOINT_FAILOVER_S:
            raise ValueError("fence budget must exceed the worst etcd election plus endpoint failover")

    @property
    def margin(self) -> float:
        return self.margin_s if self.margin_s is not None else self.ttl_s - self.fence_after_s


@dataclass
class _Held:
    lease_id: int
    epoch: Epoch
    last_ack_send: float
    granted_ttl: float


class LeaseKeeper:
    def __init__(self, etcd: EtcdClient, *, timings: LeaseTimings | None = None,
                 clock: Callable[[], float] = time.monotonic, fence: ExitFn = hard_exit,
                 leader_key: str = LEADER_KEY, wall: Callable[[], float] = time.time,
                 on_suspended_fence: Callable[[float], None] | None = None,
                 suspend_clock: SuspendClock | None = None, backstop: ExitFn | None = None,
                 backstop_after_s: float = FENCE_BACKSTOP_S) -> None:
        self._etcd = etcd
        self.timings = timings or LeaseTimings()
        self._clock = clock
        self._wall = wall
        self.on_suspended_fence = on_suspended_fence
        self._suspend_clock = suspend_clock
        self._last_iter: tuple[float, float] | None = None
        self._last_suspend: tuple[float, float] | None = None
        self._gap_s = 0.0
        self._slept_s = 0.0
        self.suspended_fences = 0
        self._fence_fn = fence
        # the fence's exit, forced after `backstop_after_s` (module docstring); production (fence = hard_exit) gets
        # `os._exit`, an injected fence none unless one is injected too, so tests never exit
        self._backstop: ExitFn | None = backstop if backstop is not None else (
            _exit_now if fence is hard_exit else None)
        self._backstop_after_s = backstop_after_s
        self._key = leader_key
        self._lock = threading.Lock()
        self._held: _Held | None = None
        self._deadline: tuple[float, DeadlineReason] | None = None
        self._next_renew = 0.0
        self._fenced: str | None = None
        self._cond = threading.Condition(self._lock)    # wakes the fence-deadline thread (ack, release, fence, stop)
        self._watch_stop = False
        self._watch_thread: threading.Thread | None = None
        self._loop_stall_s: float | None = None          # single-PC loop watchdog; None = off (AWS: systemd)
        self._loop_beat = 0.0                            # monotonic time of the last event-loop beat (or re-base)
        self.loop_beat_rebases = 0
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._thread: threading.Thread | None = None
        self.renew_latencies: list[float] = []      # recent keepalive round trips (lease-renew p99 metric)

    # --- queries (any thread) ----------------------------------------------------------------------
    @property
    def fenced(self) -> str | None:
        return self._fenced

    @property
    def epoch(self) -> Epoch | None:
        with self._lock:
            return self._held.epoch if self._held is not None else None

    def holds_lease(self) -> bool:
        with self._lock:
            return self._held is not None and self._fenced is None

    def lease_deadline(self) -> float | None:
        """Monotonic instant until which externally visible actions are allowed."""
        with self._lock:
            h = self._held
            if h is None or self._fenced is not None:
                return None
            return h.last_ack_send + h.granted_ttl - self.timings.margin

    def lease_valid(self, min_remaining_s: float = 0.0) -> bool:
        """Synchronous check before any externally visible action (§2): broker sessions, token
        refreshes, notifications. `min_remaining_s` serves e.g. the 8 s token-refresh rule (§13; at most
        ~TTL - margin = fence 12 s remains right after a renewal, so a bound must stay below fence - renew)."""
        deadline = self.lease_deadline()
        return deadline is not None and self._clock() + min_remaining_s < deadline

    def remaining_s(self) -> float:
        deadline = self.lease_deadline()
        return 0.0 if deadline is None else max(0.0, deadline - self._clock())

    def leader(self) -> KeyValue | None:
        """Current holder of the leader key (blocking etcd read; call via to_thread)."""
        return self._etcd.get(self._key, timeout_s=self.timings.request_timeout_s)

    # --- campaign / release (blocking; call via asyncio.to_thread) ---------------------------------
    def campaign(self, node_id: str) -> Epoch | None:
        """Try to take the leader key. Returns the new epoch, or None when another node holds it."""
        if self._fenced is not None:
            return None
        t = self.timings
        send = self._clock()
        grant = self._etcd.lease_grant(t.ttl_s, timeout_s=t.request_timeout_s)
        try:
            res = self._etcd.create_if_absent(self._key, node_id, lease_id=grant.lease_id,
                                              timeout_s=t.request_timeout_s)
        except EtcdError:
            self._revoke_quietly(grant.lease_id)
            raise
        if not res.succeeded:
            self._revoke_quietly(grant.lease_id)
            return None
        epoch = Epoch(res.cluster_id or grant.cluster_id, res.revision)
        with self._lock:
            self._held = _Held(grant.lease_id, epoch, send, float(min(grant.ttl_s, t.ttl_s)))
            self._next_renew = send + t.renew_interval_s
            self._deadline = None
            self._loop_beat = max(self._loop_beat, send)  # the loop called campaign (to_thread): alive at `send`
            self._cond.notify_all()
        self._wake.set()
        log.info("won leader lease %d, epoch %s", grant.lease_id, epoch.label)
        return epoch

    def release(self) -> None:
        """End of DRAINING: revoke the lease (the key goes with it) and clear the deadline."""
        with self._lock:
            held, self._held, self._deadline = self._held, None, None
            self._cond.notify_all()                     # the fence-deadline thread stops waiting for this lease
        if held is not None:
            self._revoke_quietly(held.lease_id)

    def _revoke_quietly(self, lease_id: int) -> None:
        try:
            self._etcd.lease_revoke(lease_id, timeout_s=self.timings.request_timeout_s)
        except Exception as exc:   # the TTL expires it anyway
            log.warning("lease revoke %d failed: %r", lease_id, exc)

    # --- deadlines ---------------------------------------------------------------------------------
    def begin_leader_init(self) -> None:
        with self._lock:
            self._deadline = (self._clock() + self.timings.leader_init_deadline_s, "init_failed")
        self._wake.set()

    def reached_leader(self) -> None:
        with self._lock:
            self._deadline = None

    def begin_draining(self) -> None:
        with self._lock:
            self._deadline = (self._clock() + self.timings.draining_deadline_s, "abdicate")
        self._wake.set()

    def deadline(self) -> tuple[float, DeadlineReason] | None:
        with self._lock:
            return self._deadline

    # --- single-PC loop watchdog -------------------------------------------------------------------
    def enable_loop_watchdog(self, stall_s: float = LOOP_STALL_EXIT_S) -> None:
        """Single PC only (`XTNL_SINGLE_PC=1`, `build_engine`; never on AWS, where systemd `WatchdogSec=3` kills a
        stalled loop): while this keeper holds the lease, an event loop silent (`note_loop_beat`) for more than
        `stall_s` hard-exits the engine through the fence path (`watchdog: event loop stalled N s`, exit 79), so a
        frozen loop with a live keeper cannot keep the lease (zombie leader). A keeper iteration gap above
        `SUSPEND_GAP_S` (the whole process stalled or slept) re-bases the beat: that is not a loop death."""
        if not 0.0 < stall_s < self.timings.fence_after_s:
            raise ValueError("loop watchdog must fire before the fence (operations.md §3, §17)")
        with self._lock:
            self._loop_stall_s = stall_s
            self._loop_beat = self._clock()

    @property
    def loop_watchdog_s(self) -> float | None:
        return self._loop_stall_s

    def note_loop_beat(self) -> None:
        """The event loop's heartbeat (`LoopWatchdog`, every 1 s): no I/O, no lock, never blocks."""
        self._loop_beat = self._clock()

    def _rebase_loop_beat(self, now: float, gap_s: float) -> None:
        if self._loop_stall_s is not None and gap_s > SUSPEND_GAP_S:
            self._loop_beat = max(self._loop_beat, now)   # the whole process did not run: not a loop death
            self.loop_beat_rebases += 1

    def _loop_stalled_s(self, now: float) -> float | None:
        limit = self._loop_stall_s
        if limit is None:
            return None
        silent = now - self._loop_beat
        return silent if silent > limit else None

    # --- the keeper iteration ----------------------------------------------------------------------
    def _label(self, reason: str, gap_s: float, slept_s: float) -> tuple[str, bool]:
        """The fence reason with its suspend / stall note, and whether it is a sleep fence."""
        if slept_s > SUSPEND_GAP_S:
            return f"{reason} (process suspended {slept_s:.0f} s)", True
        if gap_s > SUSPEND_GAP_S:
            return f"{reason} (process stalled {gap_s:.0f} s)", False
        return reason, False

    def _claim_locked(self, reason: str) -> bool:
        """Under `self._lock`: take the fence (once per keeper)."""
        if self._fenced is not None:
            return False
        self._fenced = reason
        self._cond.notify_all()
        return True

    def _fence(self, reason: str) -> None:
        slept = self._slept_s
        reason, suspended = self._label(reason, self._gap_s, slept)
        with self._lock:
            if not self._claim_locked(reason):
                return
        self._finish_fence(reason, suspended, slept)

    def _finish_fence(self, reason: str, suspended: bool, slept: float) -> None:
        if self._backstop is not None:
            # armed before any I/O: the hook's file write and every log call below can block (stalled stderr pipe)
            timer = threading.Timer(self._backstop_after_s, self._backstop, (reason,))
            timer.daemon = True
            timer.name = "lease-fence-backstop"
            timer.start()
        if suspended:
            self.suspended_fences += 1
            hook = self.on_suspended_fence
            if hook is not None:
                try:
                    hook(slept)                 # best effort, synchronous: the fence follows at once
                except Exception:
                    log.exception("sleep fence not recorded")
        self._fence_fn(reason)                  # production: hard_exit logs the reason after arming its own exit

    def _read_suspend(self) -> tuple[float, float] | None:
        if self._suspend_clock is None:
            return None
        try:
            return self._suspend_clock()
        except Exception:
            return None

    def _note_iteration(self, now: float, *, within_tick: bool = False) -> float:
        """The gap since the previous iteration (monotonic and wall: the process did not run) and the part of it
        the machine slept (the suspend clock's sleeping minus its non-sleeping gap; 0 without a readable clock).
        `within_tick` (after the keepalive returned, chaos F4): the window of the keepalive call is added to the
        same iteration (the larger gap, the slept parts summed), so a freeze during the call is labelled too.
        Returns this window's own gap."""
        wall = self._wall()
        last, self._last_iter = self._last_iter, (now, wall)
        gap = 0.0 if last is None else max(now - last[0], wall - last[1], 0.0)
        reading = self._read_suspend()
        before, self._last_suspend = self._last_suspend, reading
        slept = 0.0 if before is None or reading is None else max(
            (reading[0] - before[0]) - (reading[1] - before[1]), 0.0)
        if within_tick:
            self._gap_s = max(self._gap_s, gap)
            self._slept_s += slept
        else:
            self._gap_s, self._slept_s = gap, slept
        return gap

    def tick(self) -> None:
        """One iteration: deadlines, fence, renewal."""
        if self._fenced is not None:
            return
        now = self._clock()
        self._rebase_loop_beat(now, self._note_iteration(now))
        with self._lock:
            held, deadline = self._held, self._deadline
        if deadline is not None and now >= deadline[0]:
            if held is not None:
                self._revoke_quietly(held.lease_id)
            self._fence(f"{deadline[1]}: deadline passed")
            return
        if held is None:
            return
        t = self.timings
        if now - held.last_ack_send >= t.fence_after_s:
            self._fence(f"fence: lease not renewed for {now - held.last_ack_send:.1f} s")
            return
        stalled = self._loop_stalled_s(now)
        if stalled is not None:
            self._fence(f"watchdog: event loop stalled {stalled:.0f} s")
            return
        if now < self._next_renew:
            return
        budget = held.last_ack_send + t.fence_after_s - now
        send = now
        try:
            ttl = self._etcd.lease_keepalive(held.lease_id, timeout_s=min(t.request_timeout_s, budget))
        except Exception as exc:
            log.warning("lease keepalive failed: %r; retrying at once", exc)
            self._next_renew = self._clock() + t.retry_pause_s
            ttl = None
        # the clocks again (chaos F4): a freeze or a sleep during the call is named by the fence that follows
        now2 = self._clock()
        self._rebase_loop_beat(now2, self._note_iteration(now2, within_tick=True))
        if self._fenced is not None:
            return                            # the fence-deadline thread fenced while the call hung
        if ttl is not None:
            if ttl <= 0:
                with self._lock:
                    still_held = self._held is held
                if not still_held:
                    # release() revoked this lease while the keepalive was in flight (end of DRAINING or
                    # SAFE_HOLD at LEADER_INIT): TTL 0 is the revoke's answer, not a lost lease.
                    log.info("lease %d released during keepalive; ignoring its TTL 0", held.lease_id)
                    return
                self._fence("fence: etcd reports the lease expired")
                return
            with self._lock:
                if self._held is held and self._fenced is None:   # a late ack never revives a fenced lease
                    held.last_ack_send = send
                    held.granted_ttl = float(min(ttl, t.ttl_s))
                    self._cond.notify_all()                         # re-arm the fence deadline
            self._next_renew = send + t.renew_interval_s
            self.renew_latencies = (self.renew_latencies + [now2 - send])[-300:]
        with self._lock:
            released = self._held is not held
        if released:
            return                            # release() ran while the keepalive was in flight: no fence
        if now2 - held.last_ack_send >= t.fence_after_s:
            self._fence(f"fence: lease not renewed for {now2 - held.last_ack_send:.1f} s")

    def _sleep_s(self) -> float:
        now = self._clock()
        cands = [0.25]
        with self._lock:
            held, deadline = self._held, self._deadline
        if held is not None:
            cands += [self._next_renew - now, held.last_ack_send + self.timings.fence_after_s - now]
        if deadline is not None:
            cands.append(deadline[0] - now)
        return max(0.005, min(cands))

    # --- fence deadline (independent of the keeper's own calls) ------------------------------------
    def check_fence_deadline(self, armed_reading: tuple[float, float] | None = None,
                             stall_hint_s: float | None = None) -> bool:
        """Fence now if the held lease's last acknowledged keepalive is `fence_after_s` old: under the lock, the
        same held object, no newer ack, not fenced yet (then the ordinary, idempotent fence path). The stall note is
        the largest of this check's own lateness past the deadline, `stall_hint_s` (the deadline thread's largest
        gap between two of its own passes since arming: the whole process did not run) and the keeper's last
        iteration gap; without the hint, the lateness alone. The sleep note is the suspend clock since
        `armed_reading`. True when this call fenced. Called by the fence-deadline thread; tests call it directly."""
        with self._lock:
            h = self._held
            if h is None or self._fenced is not None:
                return False
            now = self._clock()
            due = h.last_ack_send + self.timings.fence_after_s
            if now < due:
                return False
            reading = self._read_suspend()
            slept = 0.0 if armed_reading is None or reading is None else max(
                (reading[0] - armed_reading[0]) - (reading[1] - armed_reading[1]), 0.0)
            gap = now - due if stall_hint_s is None else max(now - due, stall_hint_s, self._gap_s)
            reason, suspended = self._label(f"fence: lease not renewed for {now - h.last_ack_send:.1f} s",
                                            gap, slept)
            if not self._claim_locked(reason):
                return False
        self._finish_fence(reason, suspended, slept)
        return True

    def _watch_fence(self) -> None:
        """The fence-deadline thread (chaos F4): wakes at `last_ack_send + fence_after_s` (re-armed by every
        acknowledged keepalive, at most `FENCE_WATCH_POLL_S` between clock reads) and fences even while the keeper
        thread hangs in an etcd call or a log write. Every wait is bounded by `FENCE_WATCH_POLL_S`, so a longer
        gap between two of its passes (monotonic or wall) means the whole process did not run: the largest such gap
        since arming is the fence's stall hint (`process stalled N s`, even when this thread wins the race on thaw)."""
        armed: tuple[_Held, float] | None = None
        reading: tuple[float, float] | None = None
        prev: tuple[float, float] | None = None          # this thread's previous pass (monotonic, wall)
        stall_hint = 0.0
        while True:
            with self._lock:
                if self._watch_stop or self._fenced is not None:
                    return
                mono, wall = self._clock(), self._wall()
                wake_gap = 0.0 if prev is None else max(mono - prev[0], wall - prev[1], 0.0)
                prev_mono = None if prev is None else prev[0]
                prev = (mono, wall)
                h = self._held
                if h is None:
                    armed, stall_hint = None, 0.0
                    self._cond.wait(FENCE_WATCH_POLL_S)
                    continue
                if armed is None or armed[0] is not h or armed[1] != h.last_ack_send:
                    armed, reading = (h, h.last_ack_send), self._read_suspend()
                    # a gap that began after the new ack's send time belongs to the new arming
                    stall_hint = wake_gap if prev_mono is not None and prev_mono >= h.last_ack_send else 0.0
                else:
                    stall_hint = max(stall_hint, wake_gap)
                left = h.last_ack_send + self.timings.fence_after_s - mono
                if left > 0:
                    self._cond.wait(min(left, FENCE_WATCH_POLL_S))
                    continue
            try:
                if self.check_fence_deadline(reading, stall_hint):
                    return
            except Exception:       # never let the deadline thread die silently; the keeper still fences
                log.exception("lease fence deadline check failed")
                return

    # --- thread ------------------------------------------------------------------------------------
    def _run(self) -> None:
        while not self._stop.is_set() and self._fenced is None:
            try:
                self.tick()
            except Exception:       # never let the keeper die silently; the link task notices death
                log.exception("lease keeper iteration failed")
            self._wake.wait(self._sleep_s())
            self._wake.clear()

    def start(self) -> None:
        if self._thread is not None:
            return
        decouple_keeper_logging()
        self._thread = threading.Thread(target=self._run, name="lease-keeper", daemon=True)
        self._thread.start()
        self._watch_thread = threading.Thread(target=self._watch_fence, name="lease-fence-deadline", daemon=True)
        self._watch_thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        with self._lock:
            self._watch_stop = True
            self._cond.notify_all()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
        if self._watch_thread is not None:
            self._watch_thread.join(timeout=1.0)

    def is_alive(self) -> bool:
        return self._thread is not None and self._thread.is_alive()
