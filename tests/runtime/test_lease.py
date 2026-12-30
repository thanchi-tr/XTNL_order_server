"""LeaseKeeper timing with a fake clock and a fake etcd (operations.md §2, §3, §4 deadlines)."""
from __future__ import annotations

import time

import pytest

from src.runtime.etcd import LEADER_KEY, EtcdError
from src.runtime.lease import LeaseKeeper, LeaseTimings
from tests.runtime.fakes import Exits, FakeClock, FakeEtcd


def keeper(clock: FakeClock | None = None) -> tuple[LeaseKeeper, FakeEtcd, Exits, FakeClock]:
    clk = clock or FakeClock(1000.0)
    etcd = FakeEtcd(clk)
    exits = Exits()
    return LeaseKeeper(etcd, clock=clk, fence=exits), etcd, exits, clk


def run_until(k: LeaseKeeper, clk: FakeClock, until: float, step: float = 0.1) -> None:
    while clk.t < until:
        clk.t = min(until, clk.t + step)
        k.tick()


def test_ordering_and_budget_are_validated() -> None:
    t = LeaseTimings()
    assert (t.watchdog_s, t.fence_after_s, t.ttl_s, t.margin) == (3.0, 12.0, 15, 3.0)
    with pytest.raises(ValueError):
        LeaseTimings(fence_after_s=15.0)            # fence must be < TTL
    with pytest.raises(ValueError):
        LeaseTimings(watchdog_s=12.0)               # watchdog must be < fence
    with pytest.raises(ValueError):
        LeaseTimings(renew_interval_s=3.0)          # renew must be < watchdog
    with pytest.raises(ValueError):
        LeaseTimings(fence_after_s=7.5, watchdog_s=2.0)   # 6.5 s budget < election + failover


def test_campaign_wins_and_second_node_loses() -> None:
    k, etcd, _, clk = keeper()
    epoch = k.campaign("n1")
    assert epoch is not None and epoch.cluster_id == "c1" and epoch.revision == etcd.kv[LEADER_KEY].create_revision
    assert k.holds_lease() and k.lease_valid()
    assert k.lease_deadline() == pytest.approx(clk.t + 15 - 3)
    other = LeaseKeeper(etcd, clock=clk, fence=Exits())
    granted_before = len(etcd.leases)
    assert other.campaign("n2") is None
    assert len(etcd.leases) == granted_before            # the loser revoked its lease
    assert other.leader() is not None and other.leader().value == "n1"  # type: ignore[union-attr]


def test_renews_every_second() -> None:
    k, etcd, _, clk = keeper()
    k.campaign("n1")
    run_until(k, clk, clk.t + 5.0, step=0.25)
    assert etcd.calls.count("keepalive") == 5
    assert k.lease_deadline() == pytest.approx(clk.t + 12, abs=0.11)


def test_fence_fires_at_12s_never_before() -> None:
    k, etcd, exits, clk = keeper()
    t0 = clk.t
    k.campaign("n1")
    etcd.down = True
    run_until(k, clk, t0 + 11.9, step=0.05)
    assert exits.reasons == [] and k.fenced is None
    assert k.lease_valid()                                # deadline = t0 + 12
    assert k.lease_valid(min_remaining_s=0.2) is False
    run_until(k, clk, t0 + 12.0, step=0.05)
    assert len(exits.reasons) == 1 and exits.reasons[0].startswith("fence")
    assert not k.lease_valid() and k.lease_deadline() is None
    run_until(k, clk, t0 + 20.0)
    assert len(exits.reasons) == 1                        # fires once
    assert etcd.calls.count("keepalive") > 100            # retried at once, not once per second


def test_recovery_before_the_fence_resets_the_clock() -> None:
    k, etcd, exits, clk = keeper()
    t0 = clk.t
    k.campaign("n1")
    etcd.down = True
    run_until(k, clk, t0 + 11.0)
    etcd.down = False
    run_until(k, clk, t0 + 11.2)
    etcd.down = True
    run_until(k, clk, t0 + 22.9)
    assert exits.reasons == []
    run_until(k, clk, t0 + 23.3)
    assert len(exits.reasons) == 1


def test_lease_reported_gone_fences_immediately() -> None:
    k, etcd, exits, clk = keeper()
    k.campaign("n1")
    etcd.keepalive_ttl = 0
    run_until(k, clk, clk.t + 1.0)
    assert exits.reasons == ["fence: etcd reports the lease expired"]


def test_slow_keepalive_cannot_push_past_the_fence() -> None:
    k, etcd, exits, clk = keeper()
    t0 = clk.t
    k.campaign("n1")
    etcd.down = True
    run_until(k, clk, t0 + 11.5, step=0.25)
    real = etcd.lease_keepalive
    budgets: list[float] = []

    def slow(lease_id: int, *, timeout_s: float) -> int:
        budgets.append(timeout_s)
        assert clk.t + timeout_s <= t0 + 12.0 + 1e-9      # bounded by the time left to the fence
        clk.advance(timeout_s)                            # the call hangs for its whole budget
        return real(lease_id, timeout_s=timeout_s)

    etcd.lease_keepalive = slow  # type: ignore[method-assign]
    while not exits.reasons and clk.t < t0 + 13:
        clk.advance(0.01)
        k.tick()
    assert budgets and len(exits.reasons) == 1
    assert clk.t <= t0 + 12.0 + 0.011


def test_leader_init_deadline_revokes_and_exits() -> None:
    k, etcd, exits, clk = keeper()
    t0 = clk.t
    k.campaign("n1")
    k.begin_leader_init()
    run_until(k, clk, t0 + 119.9, step=0.5)
    assert exits.reasons == []
    run_until(k, clk, t0 + 120.0, step=0.1)
    assert exits.reasons == ["init_failed: deadline passed"]
    assert "revoke" in etcd.calls and LEADER_KEY not in etcd.kv


def test_reached_leader_clears_the_init_deadline() -> None:
    k, _, exits, clk = keeper()
    k.campaign("n1")
    k.begin_leader_init()
    run_until(k, clk, clk.t + 60)
    k.reached_leader()
    assert k.deadline() is None
    run_until(k, clk, clk.t + 100, step=0.5)
    assert exits.reasons == []


def test_draining_deadline_10s() -> None:
    k, etcd, exits, clk = keeper()
    k.campaign("n1")
    k.begin_draining()
    t0 = clk.t
    run_until(k, clk, t0 + 9.9)
    assert exits.reasons == []
    run_until(k, clk, t0 + 10.0)
    assert exits.reasons == ["abdicate: deadline passed"] and LEADER_KEY not in etcd.kv


def test_release_revokes_and_clears() -> None:
    k, etcd, exits, clk = keeper()
    k.campaign("n1")
    k.begin_draining()
    k.release()
    assert LEADER_KEY not in etcd.kv and not k.holds_lease() and k.deadline() is None
    run_until(k, clk, clk.t + 30)
    assert exits.reasons == [] and k.remaining_s() == 0.0


def test_no_campaign_after_fence() -> None:
    k, etcd, exits, clk = keeper()
    k.campaign("n1")
    etcd.keepalive_ttl = 0
    run_until(k, clk, clk.t + 1.0)
    etcd.keepalive_ttl = None
    assert k.campaign("n1") is None


def test_thread_renews_off_the_event_loop() -> None:
    etcd = FakeEtcd(FakeClock())
    etcd.clock = time.monotonic  # type: ignore[assignment]
    exits = Exits()
    k = LeaseKeeper(etcd, timings=LeaseTimings(renew_interval_s=0.02), fence=exits)
    k.start()
    try:
        assert k.campaign("n1") is not None
        deadline = time.monotonic() + 2.0
        while etcd.calls.count("keepalive") < 3 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert etcd.calls.count("keepalive") >= 3 and k.is_alive() and exits.reasons == []
        assert k.renew_latencies
    finally:
        k.stop()
    assert not k.is_alive()


def test_release_during_keepalive_does_not_fence() -> None:
    """release() revokes the lease after tick() captured it but before its keepalive lands: etcd
    answers TTL 0, which is the revoke, not a lost lease, so a clean drain must not fence-exit."""
    k, etcd, exits, clk = keeper()
    k.campaign("n1")
    real = etcd.lease_keepalive

    def racing(lease_id: int, *, timeout_s: float) -> int:
        k.release()                                       # the DRAINING thread wins the race
        return real(lease_id, timeout_s=timeout_s)        # the lease is gone: TTL 0

    etcd.lease_keepalive = racing  # type: ignore[method-assign]
    clk.advance(1.0)
    k.tick()
    assert exits.reasons == [] and k.fenced is None and not k.holds_lease()


def test_release_during_a_failing_keepalive_at_the_fence_edge_does_not_fence() -> None:
    """Skeptic review: the keepalive in flight when release() runs fails and uses the rest of the fence
    budget. The post-keepalive age check fenced on the released lease; a clean drain must end in STANDBY."""
    k, etcd, exits, clk = keeper()
    t0 = clk.t
    k.campaign("n1")
    etcd.down = True
    run_until(k, clk, t0 + 11.0, step=0.05)               # renewals failing; still inside the fence budget
    assert exits.reasons == []

    def racing(lease_id: int, *, timeout_s: float) -> int:
        k.release()                                       # DRAINING's release lands meanwhile
        clk.advance(timeout_s)                            # the attempt burns the remaining budget
        raise ConnectionError("etcd unreachable")

    etcd.lease_keepalive = racing  # type: ignore[method-assign]
    clk.t = max(clk.t, k._next_renew)
    k.tick()
    assert exits.reasons == [] and k.fenced is None and not k.holds_lease()


# ============================================================ chaos F4: keeper logging, fence deadline, loop watchdog
import asyncio  # noqa: E402
import logging  # noqa: E402
import threading  # noqa: E402
from collections.abc import Callable, Iterator  # noqa: E402
from pathlib import Path  # noqa: E402

from src.observability import logs as L  # noqa: E402
from src.runtime import lease as lease_mod  # noqa: E402
from src.runtime.exits import exit_code  # noqa: E402


def wait_for(cond: Callable[[], bool], limit_s: float) -> bool:
    end = time.monotonic() + limit_s
    while time.monotonic() < end:
        if cond():
            return True
        time.sleep(0.01)
    return cond()


class Stalled(logging.Handler):
    """A handler blocked in emit() until released (a stderr pipe its reader stopped draining)."""

    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.go = threading.Event()
        self.entered = threading.Event()
        self.got: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.entered.set()
        self.go.wait()
        self.got.append(record.getMessage())


@pytest.fixture
def stalled_root_queue() -> Iterator[Stalled]:
    """The engine's set-up: the root's (stalled) handler behind the process-wide non-blocking queue."""
    root = logging.getLogger()
    saved_handlers, saved_level = list(root.handlers), root.level
    for h in saved_handlers:
        root.removeHandler(h)
    stalled = Stalled()
    root.addHandler(stalled)
    root.setLevel(logging.DEBUG)
    L.install_nonblocking(root)
    try:
        yield stalled
    finally:
        stalled.go.set()
        L.uninstall_nonblocking()
        root.removeHandler(stalled)
        for h in saved_handlers:
            root.addHandler(h)
        root.setLevel(saved_level)


def test_a_stalled_log_handler_does_not_block_tick(stalled_root_queue: Stalled) -> None:
    """Live 2026-12-31: the keeper's etcd client logged every failed try synchronously to stderr; a stalled pipe
    held the keeper thread and the fence ran late (58.5 s once). With the root queue (no keeper queue installed) the
    keeper and etcd loggers return at once and the fence still lands at 12 s; every line is kept."""
    k, etcd, exits, clk = keeper()
    t0 = clk.t
    k.campaign("n1")

    def failing(lease_id: int, *, timeout_s: float) -> int:
        logging.getLogger("src.runtime.etcd").warning("etcd /v3/lease/keepalive failed; trying next endpoint")
        raise EtcdError("down")
    etcd.lease_keepalive = failing  # type: ignore[method-assign]
    done = threading.Event()

    def drive() -> None:
        run_until(k, clk, t0 + 12.0, step=0.5)
        done.set()
    threading.Thread(target=drive, daemon=True).start()
    assert done.wait(1.5), "a log call on the keeper thread blocked on the stalled handler"
    assert exits.reasons and exits.reasons[0].startswith("fence: lease not renewed for 12.0 s")
    assert stalled_root_queue.entered.wait(1.0)          # the listener is the one stuck, never the keeper
    stalled_root_queue.go.set()
    assert L.drain_logging(2.0)
    assert sum("trying next endpoint" in m for m in stalled_root_queue.got) >= 20   # nothing dropped


def test_decouple_keeper_logging_also_queues_the_etcd_client_logger() -> None:
    """Without the root queue (tests, a tool): the etcd client's warnings on the keeper thread are queued too."""
    root = logging.getLogger()
    stalled = Stalled()
    root.addHandler(stalled)
    old = root.level
    root.setLevel(logging.DEBUG)
    try:
        lease_mod.decouple_keeper_logging()
        done = threading.Event()

        def log_on_keeper_thread() -> None:
            logging.getLogger("src.runtime.etcd").warning("etcd try failed")
            lease_mod.log.warning("keepalive failed")
            done.set()
        threading.Thread(target=log_on_keeper_thread, daemon=True).start()
        assert done.wait(1.0)
        assert stalled.entered.wait(1.0)
    finally:
        stalled.go.set()
        lease_mod.restore_keeper_logging()
        root.removeHandler(stalled)
        root.setLevel(old)
    assert logging.getLogger("src.runtime.etcd").propagate and lease_mod.log.propagate
    assert sorted(stalled.got) == ["etcd try failed", "keepalive failed"]


class Hang:
    """A keepalive that hangs (an etcd call stuck during a host stall) until released, then answers `ttl`."""

    def __init__(self, ttl: int = 15) -> None:
        self.entered = threading.Event()
        self.release = threading.Event()
        self.ttl = ttl

    def __call__(self, lease_id: int, *, timeout_s: float) -> int:
        self.entered.set()
        self.release.wait(5.0)
        return self.ttl


def test_fence_deadline_fires_at_12s_while_a_keepalive_hangs_and_a_late_ack_cannot_save_it() -> None:
    k, etcd, exits, clk = keeper()
    t0 = clk.t
    k.campaign("n1")
    hang = Hang()
    etcd.lease_keepalive = hang  # type: ignore[method-assign]
    clk.t = t0 + 1.0
    stuck = threading.Thread(target=k.tick, daemon=True)
    stuck.start()
    assert hang.entered.wait(1.0)
    clk.t = t0 + 11.99
    assert k.check_fence_deadline() is False and exits.reasons == []
    clk.t = t0 + 12.0
    assert k.check_fence_deadline() is True
    assert exits.reasons == ["fence: lease not renewed for 12.0 s"]
    assert k.check_fence_deadline() is False                 # idempotent
    clk.t = t0 + 12.3
    hang.release.set()                                       # the ack lands late, after the fence
    stuck.join(1.0)
    assert not stuck.is_alive()
    assert exits.reasons == ["fence: lease not renewed for 12.0 s"]
    assert not k.lease_valid() and k.lease_deadline() is None and k.fenced is not None
    assert k._held is not None and k._held.last_ack_send == t0   # the late ack never revived the lease


def test_the_fence_deadline_thread_fences_at_12s_while_the_keeper_thread_hangs() -> None:
    """The real threads (start()): the keeper thread is stuck in its keepalive; the deadline thread fences."""
    clk = FakeClock(1000.0)
    etcd = FakeEtcd(clk)
    exits = Exits()
    k = LeaseKeeper(etcd, clock=clk, fence=exits)
    hang = Hang()
    k.start()
    try:
        t0 = clk.t
        k.campaign("n1")
        etcd.lease_keepalive = hang  # type: ignore[method-assign]
        clk.t = t0 + 1.0
        assert hang.entered.wait(2.0)
        while clk.t < t0 + 11.9:                              # the process runs on (one jump would be a freeze)
            clk.t = min(t0 + 11.9, clk.t + 0.25)
            time.sleep(0.05)
        time.sleep(0.4)
        assert exits.reasons == []
        clk.t = t0 + 12.0
        assert wait_for(lambda: bool(exits.reasons), 1.0), "the deadline thread did not fence"
        assert exits.reasons == ["fence: lease not renewed for 12.0 s"] and hang.entered.is_set()
    finally:
        hang.release.set()
        k.stop()


def test_release_cancels_the_fence_deadline() -> None:
    clk = FakeClock(1000.0)
    etcd = FakeEtcd(clk)
    exits = Exits()
    k = LeaseKeeper(etcd, clock=clk, fence=exits)
    k.start()
    try:
        t0 = clk.t
        k.campaign("n1")
        k.release()
        clk.t = t0 + 30.0
        time.sleep(0.6)                                       # > 2 deadline-thread polls
        assert exits.reasons == [] and k.check_fence_deadline() is False and k.fenced is None
        assert k._watch_thread is not None and k._watch_thread.is_alive()
    finally:
        k.stop()
    assert k._watch_thread is not None and not k._watch_thread.is_alive()


def test_a_freeze_during_the_keepalive_is_labelled_a_stall() -> None:
    """The gap clock is taken again after the call: a process frozen 8 s inside the keepalive is named."""
    clk = FakeClock(1000.0)
    etcd = FakeEtcd(clk)
    exits = Exits()
    k = LeaseKeeper(etcd, clock=clk, fence=exits, wall=clk)
    t0 = clk.t
    k.campaign("n1")
    etcd.down = True
    run_until(k, clk, t0 + 5.0, step=0.1)

    def frozen(lease_id: int, *, timeout_s: float) -> int:
        clk.advance(8.0)                                      # the whole process did not run
        raise EtcdError("timeout")
    etcd.lease_keepalive = frozen  # type: ignore[method-assign]
    clk.t = max(clk.t, k._next_renew) + 0.01
    k.tick()
    assert len(exits.reasons) == 1 and "(process stalled 8 s)" in exits.reasons[0]
    assert exits.reasons[0].startswith("fence: lease not renewed for 13.")


def test_a_sleep_during_the_keepalive_is_a_sleep_fence() -> None:
    clk = FakeClock(1000.0)
    awake = FakeClock(0.0)
    etcd = FakeEtcd(clk)
    exits = Exits()
    slept: list[float] = []
    k = LeaseKeeper(etcd, clock=clk, fence=exits, wall=clk, suspend_clock=lambda: (clk.t, awake.t),
                    on_suspended_fence=slept.append)
    t0 = clk.t
    k.campaign("n1")
    etcd.down = True
    run_until(k, clk, t0 + 5.0, step=0.1)

    def asleep(lease_id: int, *, timeout_s: float) -> int:
        clk.advance(30.0)                                     # the PC slept: the awake clock stood still
        raise EtcdError("timeout")
    etcd.lease_keepalive = asleep  # type: ignore[method-assign]
    clk.t = max(clk.t, k._next_renew) + 0.01
    awake.t = clk.t - 1000.0
    k.tick()
    assert len(exits.reasons) == 1 and "(process suspended 30 s)" in exits.reasons[0]
    assert k.suspended_fences == 1 and slept and slept[0] == pytest.approx(30.0, abs=0.1)


def test_a_freeze_named_by_the_deadline_threads_stall_hint() -> None:
    """Review C4: both clocks frozen 14 s starting 1 s after the ack; the deadline thread wins the race on thaw.
    Its lateness past the due time is 3 s, so only the hint (its own 14 s pass gap) names the stall."""
    clk = FakeClock(1000.0)
    exits = Exits()
    k = LeaseKeeper(FakeEtcd(clk), clock=clk, fence=exits, wall=clk)
    t0 = clk.t
    k.campaign("n1")
    clk.t = t0 + 15.0                                         # thaw: 14 s frozen after a pass at t0 + 1
    assert k.check_fence_deadline(None, stall_hint_s=14.0) is True
    assert exits.reasons == ["fence: lease not renewed for 15.0 s (process stalled 14 s)"]


def test_without_the_hint_the_label_is_the_lateness_alone() -> None:
    clk = FakeClock(1000.0)
    exits = Exits()
    k = LeaseKeeper(FakeEtcd(clk), clock=clk, fence=exits, wall=clk)
    t0 = clk.t
    k.campaign("n1")
    clk.t = t0 + 15.0
    assert k.check_fence_deadline() is True
    assert exits.reasons == ["fence: lease not renewed for 15.0 s"]


def test_the_deadline_thread_measures_its_own_pass_gap() -> None:
    """The real deadline thread (no keeper thread): a 14 s jump of both clocks between two of its passes is the
    stall hint of the fence it takes on thaw."""
    clk = FakeClock(1000.0)
    exits = Exits()
    k = LeaseKeeper(FakeEtcd(clk), clock=clk, fence=exits, wall=clk)
    t0 = clk.t
    k.campaign("n1")
    clk.t = t0 + 1.0
    watch = threading.Thread(target=k._watch_fence, daemon=True)
    watch.start()
    try:
        time.sleep(0.6)                                       # > 2 passes at t0 + 1
        assert exits.reasons == []
        clk.t = t0 + 15.0                                     # the whole process did not run for 14 s
        assert wait_for(lambda: bool(exits.reasons), 1.0), "the deadline thread did not fence"
        assert len(exits.reasons) == 1 and "(process stalled 14 s)" in exits.reasons[0]
        assert exits.reasons[0].startswith("fence: lease not renewed for 15.0 s")
    finally:
        k.stop()
        watch.join(1.0)


# --- single-PC loop watchdog
def leader_with_watchdog() -> tuple[LeaseKeeper, Exits, FakeClock]:
    clk = FakeClock(1000.0)
    exits = Exits()
    k = LeaseKeeper(FakeEtcd(clk), clock=clk, fence=exits, wall=clk)
    k.enable_loop_watchdog()
    k.campaign("n1")
    return k, exits, clk


def test_loop_watchdog_fires_after_more_than_10s_of_loop_silence() -> None:
    k, exits, clk = leader_with_watchdog()
    t0 = clk.t
    assert k.loop_watchdog_s == lease_mod.LOOP_STALL_EXIT_S == 10.0
    run_until(k, clk, t0 + 10.0, step=0.1)                    # the lease renews fine; the loop is silent
    assert exits.reasons == [] and k.lease_valid()
    run_until(k, clk, t0 + 10.2, step=0.1)
    assert len(exits.reasons) == 1 and exits.reasons[0].startswith("watchdog: event loop stalled 10 s")
    assert exit_code(exits.reasons[0]) == 79
    assert not k.lease_valid()


def test_loop_watchdog_stays_quiet_while_the_loop_beats() -> None:
    k, exits, clk = leader_with_watchdog()
    t0 = clk.t
    while clk.t < t0 + 60.0:
        clk.advance(0.25)
        if int(clk.t * 4) % 4 == 0:
            k.note_loop_beat()                                # the LoopWatchdog's 1 s beat
        k.tick()
    assert exits.reasons == [] and k.lease_valid()


def test_loop_watchdog_rebases_after_a_whole_process_stall() -> None:
    k, exits, clk = leader_with_watchdog()
    t0 = clk.t
    run_until(k, clk, t0 + 3.0, step=0.1)                     # loop silent 3 s
    clk.t = t0 + 11.0                                         # the whole process stalled 8 s (> SUSPEND_GAP_S)
    k.tick()
    assert exits.reasons == [] and k.loop_beat_rebases == 1   # not a loop death; the lease still renews
    run_until(k, clk, t0 + 20.9, step=0.1)                    # 9.9 s after the re-base
    assert exits.reasons == []
    run_until(k, clk, t0 + 21.2, step=0.1)
    assert len(exits.reasons) == 1 and exits.reasons[0].startswith("watchdog: event loop stalled")


def test_loop_watchdog_is_off_by_default_and_ignores_a_non_leader() -> None:
    k, _, exits, clk = keeper()                               # AWS: never enabled (systemd WatchdogSec=3)
    assert k.loop_watchdog_s is None
    k.campaign("n1")
    run_until(k, clk, clk.t + 60.0, step=0.25)
    assert exits.reasons == []
    clk2 = FakeClock(1000.0)
    exits2 = Exits()
    standby = LeaseKeeper(FakeEtcd(clk2), clock=clk2, fence=exits2)
    standby.enable_loop_watchdog()
    run_until(standby, clk2, clk2.t + 60.0, step=0.25)       # no lease held: nothing to fence
    assert exits2.reasons == []
    with pytest.raises(ValueError):
        standby.enable_loop_watchdog(12.0)                    # must fire before the fence


def test_the_loop_watchdog_is_armed_only_on_the_single_pc(tmp_path: Path) -> None:
    from src.runtime.wiring import build_engine
    from tests.runtime.test_wiring import MOCK, cfg
    for env, armed in ((MOCK, False), ({**MOCK, "XTNL_SINGLE_PC": "1"}, True),
                       ({**MOCK, "XTNL_SINGLE_PC": "1", "NOTIFY_SOCKET": "/run/systemd/notify"}, False)):
        engine = build_engine(cfg(env, tmp_path), environ=env)
        try:
            assert (engine.keeper.loop_watchdog_s == 10.0) is armed, env
            assert armed or engine.keeper.loop_watchdog_s is None
        finally:
            asyncio.run(engine.aclose())


def test_the_loop_watchdog_beat_publishes_to_the_keeper() -> None:
    from src.main import loop_beat_lease_ok
    k, exits, clk = leader_with_watchdog()
    ok = loop_beat_lease_ok(k)
    clk.advance(9.0)
    assert ok() is True                                       # beat published; the lease (acked at 0 s) still valid
    run_until(k, clk, clk.t + 9.5, step=0.25)                 # 18.5 s since the campaign, 9.5 s since the beat
    assert exits.reasons == []
