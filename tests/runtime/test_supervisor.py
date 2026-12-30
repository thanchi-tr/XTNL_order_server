"""TaskSupervisor: restart with backoff, liveness stamps, per-task circuit, half-open, reset_task,
critical hard exit; LoopWatchdog and sd_notify (operations.md §3)."""
from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field

import pytest

from src.runtime.sdnotify import SdNotifier
from src.runtime.supervisor import LoopWatchdog, TaskContext, TaskSpec, TaskSupervisor
from tests.runtime.fakes import Exits, FakeClock


@dataclass
class Pages:
    items: list[tuple[str, str, str]] = field(default_factory=list)

    def page(self, severity: str, title: str, body: str) -> None:
        self.items.append((severity, title, body))


async def crash(ctx: TaskContext) -> None:
    await asyncio.sleep(0)
    raise RuntimeError("boom")


async def forever(ctx: TaskContext) -> None:
    while True:
        ctx.stamp()
        await asyncio.sleep(0.001)


async def settle() -> None:
    for _ in range(5):
        await asyncio.sleep(0)


def sup(*specs: TaskSpec) -> tuple[TaskSupervisor, FakeClock, Exits, Pages, list[tuple[str, str, str]]]:
    clk, exits, pages, audit = FakeClock(), Exits(), Pages(), []
    s = TaskSupervisor(list(specs), clock=clk, exit_fn=exits, pager=pages,
                       audit=lambda op, name, who: audit.append((op, name, who)))
    return s, clk, exits, pages, audit


async def test_restart_with_exponential_backoff() -> None:
    s, clk, _, _, _ = sup(TaskSpec("t", crash, max_stamp_age_s=5, backoff_base_s=1, backoff_max_s=4))
    s.start()
    delays = []
    for _ in range(4):
        await settle()
        s.poll()                                  # death noticed, restart scheduled
        assert not s.running("t")
        start = clk.t
        while not s.running("t"):
            clk.advance(0.5)
            s.poll()
        delays.append(clk.t - start)
    assert delays == [1.0, 2.0, 4.0, 4.0]          # capped at backoff_max
    assert s.restarts("t") == 4 and s.degraded() == []
    await s.stop_all()


async def test_circuit_opens_after_more_than_n_deaths_then_half_open_closes_after_clean_run() -> None:
    quarantined: list[str] = []
    behaviour = {"crash": True}

    async def flaky(ctx: TaskContext) -> None:
        if behaviour["crash"]:
            raise RuntimeError("bad input")
        await forever(ctx)

    s, clk, exits, pages, _ = sup(TaskSpec("feed", flaky, max_stamp_age_s=30, max_deaths=3, backoff_base_s=0.1,
                                           backoff_max_s=0.1, clean_run_s=60,
                                           on_quarantine=lambda: quarantined.append("feed")))
    s.start()
    for _ in range(4):
        await settle()
        s.poll()
        clk.advance(0.2)
        s.poll()
    await settle()
    s.poll()
    assert s.degraded() == ["feed"] and quarantined == ["feed"] and exits.reasons == []
    assert pages.items[-1][0] == "critical" and "circuit open" in pages.items[-1][1]
    clk.advance(599)
    s.poll()
    assert not s.running("feed")                   # no restart while open
    behaviour["crash"] = False
    clk.advance(1)
    s.poll()
    assert s.running("feed")                       # half-open: one retry
    await settle()
    clk.advance(59)
    await asyncio.sleep(0.01)                      # let it stamp at the new fake time
    s.poll()
    assert s.degraded() == ["feed"]
    clk.advance(1)
    await asyncio.sleep(0.01)
    s.poll()
    assert s.degraded() == [] and s.deaths("feed") == 0
    await s.stop_all()


async def test_half_open_death_keeps_circuit_open_for_another_10_min() -> None:
    s, clk, _, pages, _ = sup(TaskSpec("t", crash, max_stamp_age_s=5, max_deaths=0))
    s.start()
    await settle()
    s.poll()
    assert s.degraded() == ["t"]
    clk.advance(600)
    s.poll()
    await settle()
    s.poll()
    assert s.degraded() == ["t"] and "still open" in pages.items[-1][1]
    clk.advance(599)
    s.poll()
    assert not s.running("t")
    clk.advance(1)
    s.poll()
    assert s.running("t")
    await s.stop_all()


async def test_deaths_outside_the_window_do_not_count() -> None:
    s, clk, _, _, _ = sup(TaskSpec("t", crash, max_stamp_age_s=5, max_deaths=2, backoff_base_s=0.1,
                                   backoff_max_s=0.1))
    s.start()
    for _ in range(6):
        await settle()
        s.poll()
        clk.advance(400)                           # deaths spread over > 10 min
        s.poll()
    assert s.degraded() == []
    await s.stop_all()


async def test_reset_task_closes_the_circuit_and_is_audited() -> None:
    s, clk, _, _, audit = sup(TaskSpec("t", crash, max_stamp_age_s=5, max_deaths=0))
    s.start()
    await settle()
    s.poll()
    assert s.degraded() == ["t"] and s.circuit_open_age_s("t") == 0.0
    clk.advance(30)
    assert s.circuit_open_age_s("t") == 30.0
    s.reset_task("t", "alice")
    assert audit == [("reset_task", "t", "alice")] and s.degraded() == [] and s.running("t")
    assert s.circuit_open_age_s("t") is None and s.circuit_open_age_s("nope") is None
    await s.stop_all()


async def test_stale_stamp_pages_and_restarts_but_exempt_waits_do_not() -> None:
    gate = asyncio.Event()

    async def stuck(ctx: TaskContext) -> None:
        await gate.wait()

    async def polite(ctx: TaskContext) -> None:
        with ctx.exempt_wait("postgres"):
            await gate.wait()

    async def backing_off(ctx: TaskContext) -> None:
        ctx.set_exempt("BACKOFF")
        await gate.wait()

    s, clk, exits, pages, _ = sup(TaskSpec("stuck", stuck, max_stamp_age_s=5),
                                  TaskSpec("polite", polite, max_stamp_age_s=5),
                                  TaskSpec("backoff", backing_off, max_stamp_age_s=5))
    s.start()
    await settle()
    clk.advance(6)
    s.poll()
    assert [p[1] for p in pages.items] == ["task stuck stale"]
    assert s.running("polite") and s.running("backoff") and s.deaths("polite") == 0
    ctx = s.context("backoff")
    assert ctx is not None and ctx.exempt and ctx.exempt_reason == "BACKOFF"
    ctx.set_exempt(None)
    assert not ctx.exempt
    assert exits.reasons == []                     # a stale stamp never kills the process
    clk.advance(1)
    s.poll()
    assert s.running("stuck")
    await s.stop_all()


async def test_critical_task_death_hard_exits() -> None:
    s, _, exits, _, _ = sup(TaskSpec("orchestrator", crash, max_stamp_age_s=5, critical=True))
    s.start()
    await settle()
    s.poll()
    assert exits.reasons and exits.reasons[0].startswith("critical_task: orchestrator")
    await s.stop_all()


LINK = "lease-keeper-link"


async def stamps_once(ctx: TaskContext) -> None:
    """Alive but unable to stamp while the (fake) loop is stalled: it never gets another turn on its own."""
    ctx.stamp()
    await asyncio.Event().wait()


def poll_on_schedule(s: TaskSupervisor, clk: FakeClock, seconds: float, interval: float = 0.5) -> None:
    for _ in range(round(seconds / interval)):
        clk.advance(interval)
        s.poll()


async def test_a_loop_stall_never_kills_a_critical_task(caplog: pytest.LogCaptureFixture) -> None:
    """F1 (live, Dec 2026: 66 hard exits 'critical_task: lease-keeper-link: stale stamp (3-8 s)'). Before: a 4 s
    event-loop stall made the 3 s link stamp look stale on the next poll and the process hard-exited (code 78)."""
    s, clk, exits, pages, _ = sup(TaskSpec(LINK, stamps_once, max_stamp_age_s=3.0, critical=True),
                                  TaskSpec("other", stamps_once, max_stamp_age_s=3.0))
    s.start()
    await settle()
    s.poll()                                       # baseline poll at t=0
    poll_on_schedule(s, clk, 1.0)
    clk.advance(4.0)                               # the loop was blocked: no task could stamp, no poll ran
    with caplog.at_level(logging.WARNING, logger="src.runtime.supervisor"):
        s.poll()
    assert exits.reasons == [] and pages.items == []
    assert s.running(LINK) and s.running("other") and s.restarts("other") == 0
    rebased = [r for r in caplog.records if "stale-stamp ages rebased" in r.getMessage()]
    assert len(rebased) == 1 and rebased[0].levelno == logging.WARNING and "3.5 s" in rebased[0].getMessage()
    # Only the time the loop was available counts: 1.5 s before the stall (incl. its 0.5 s poll slot), then 1.5 s
    # on schedule is 3.0 s = not yet stale ...
    poll_on_schedule(s, clk, 1.5)
    assert exits.reasons == [] and pages.items == []
    # ... but a task that keeps not stamping while the loop runs is still caught: the link hard-exits as before.
    poll_on_schedule(s, clk, 0.5)
    assert exits.reasons and exits.reasons[0].startswith(f"critical_task: {LINK}: stale stamp")
    assert [p[1] for p in pages.items] == [f"task {LINK} stale", "task other stale"]
    await s.stop_all()


async def test_a_task_that_hangs_while_the_loop_runs_is_still_detected_after_its_max_age() -> None:
    s, clk, exits, pages, _ = sup(TaskSpec(LINK, stamps_once, max_stamp_age_s=3.0, critical=True),
                                  TaskSpec("feed", stamps_once, max_stamp_age_s=5.0))
    s.start()
    await settle()
    s.poll()
    poll_on_schedule(s, clk, 3.0)
    assert exits.reasons == []                     # exactly 3.0 s: not yet over the max
    poll_on_schedule(s, clk, 0.5)
    assert exits.reasons and exits.reasons[0] == f"critical_task: {LINK}: stale stamp (3.5 s)"
    poll_on_schedule(s, clk, 1.5)
    assert pages.items == [("high", f"task {LINK} stale", "no liveness stamp for 3.5 s (max 3.0 s); restarting")]
    poll_on_schedule(s, clk, 0.5)
    assert [p[1] for p in pages.items] == [f"task {LINK} stale", "task feed stale"]
    assert "5.5 s" in pages.items[-1][2]
    await s.stop_all()


async def test_the_stall_credit_is_capped_at_now_and_small_lateness_is_silent(
        caplog: pytest.LogCaptureFixture) -> None:
    s, clk, exits, pages, _ = sup(TaskSpec("t", stamps_once, max_stamp_age_s=3.0))
    s.start()
    await settle()
    s.poll()                                       # t=0
    clk.advance(1.0)
    ctx = s.context("t")
    assert ctx is not None
    ctx.stamp()                                    # stamped at t=1, inside the stall window
    clk.advance(3.0)
    with caplog.at_level(logging.WARNING, logger="src.runtime.supervisor"):
        s.poll()                                   # t=4: stall 3.5 s, 1 + 3.5 > now -> capped at 4
    assert ctx.last_stamp == 4.0
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="src.runtime.supervisor"):
        for _ in range(4):
            clk.advance(0.6)                       # a few 100 ms late each time: taken off silently
            s.poll()
    assert ctx.last_stamp == pytest.approx(4.4) and "rebased" not in caplog.text
    assert exits.reasons == [] and pages.items == []
    await s.stop_all()


async def test_a_task_that_keeps_stalling_the_loop_itself_is_caught_once_its_credit_is_used() -> None:
    """Final review (chaos rounds): every late poll forgave every task, so a task that itself blocks the loop ~8 s
    again and again and never stamps aged only 0.5 s per poll. The credit is now bounded between two of its stamps
    (STALL_CREDIT_MAX_S, 30 s): it is caught after about max age + 30 s, and a task that stamps keeps its credit."""
    from src.runtime.supervisor import STALL_CREDIT_MAX_S
    assert STALL_CREDIT_MAX_S == 30.0
    s, clk, exits, pages, _ = sup(TaskSpec("blocker", stamps_once, max_stamp_age_s=3.0),
                                  TaskSpec("healthy", stamps_once, max_stamp_age_s=3.0))
    s.start()
    await settle()
    s.poll()                                       # t=0
    healthy = s.context("healthy")
    assert healthy is not None
    for n in range(1, 4):
        clk.advance(8.5)                           # an 8 s stall before each poll
        healthy.stamp()                            # the healthy task stamps when the loop runs again ...
        s.poll()
        assert pages.items == [], n                # ... and the blocker's age is 8.5 n - 8 n: still under 3 s
    clk.advance(8.5)
    healthy.stamp()
    s.poll()                                       # credit 30 s used: 34 - 30 = 4 s > 3 s
    assert [p[1] for p in pages.items] == ["task blocker stale"]
    assert s.restarts("healthy") == 0
    await s.stop_all()


async def test_one_long_freeze_is_forgiven_in_full_so_the_fence_keeps_its_own_label() -> None:
    """Chaos re-check (2026-12-31, pc_sleep_90s): with the credit bounded from the first stall, a 90 s PC sleep
    ended as 'critical_task: lease-keeper-link: stale stamp (60.2 s)' (the F1 label) instead of the lease fence's
    'process stalled 90 s'. A task's first stall since its stamp is now taken off in full."""
    s, clk, exits, pages, _ = sup(TaskSpec(LINK, stamps_once, max_stamp_age_s=3.0, critical=True))
    s.start()
    await settle()
    s.poll()                                       # t=0
    clk.advance(90.5)                              # the whole process frozen 90 s
    s.poll()
    assert exits.reasons == [] and pages.items == []
    await s.stop_all()


async def test_add_and_run_loop() -> None:
    clk = FakeClock()
    s = TaskSupervisor([], clock=clk, exit_fn=Exits(), poll_interval_s=0.001)
    stop = asyncio.Event()
    runner = asyncio.create_task(s.run(stop))
    await asyncio.sleep(0.005)
    s.add(TaskSpec("late", forever, max_stamp_age_s=5))
    await asyncio.sleep(0.005)
    assert s.running("late")
    stop.set()
    await asyncio.wait_for(runner, 1)
    assert not s.running("late")


def test_unique_names() -> None:
    import pytest
    with pytest.raises(ValueError):
        TaskSupervisor([TaskSpec("a", forever, 1), TaskSpec("a", forever, 1)])


class FakeNotifier(SdNotifier):
    def __init__(self) -> None:
        super().__init__(notify_socket="")
        self.sent: list[str] = []

    def notify(self, state: str) -> bool:
        self.sent.append(state)
        return True


def test_watchdog_feeds_only_while_lease_ok_and_alerts_on_lag() -> None:
    n, lags = FakeNotifier(), list[float]()
    lease = {"ok": True}
    wd = LoopWatchdog(n, lease_ok=lambda: lease["ok"], on_lag=lags.append)
    wd.beat(0.01)
    wd.beat(0.25)
    lease["ok"] = False
    wd.beat(0.0)
    assert n.sent == ["WATCHDOG=1", "WATCHDOG=1"] and wd.withheld == 1
    assert lags == [0.25] and wd.max_lag_s == 0.25


async def test_watchdog_run_sends_ready_and_beats() -> None:
    n = FakeNotifier()
    wd = LoopWatchdog(n, interval_s=0.005)
    stop = asyncio.Event()
    task = asyncio.create_task(wd.run(stop))
    await asyncio.sleep(0.05)
    stop.set()
    await asyncio.wait_for(task, 1)
    assert n.sent[0] == "READY=1" and wd.beats >= 2


def test_sd_notify_is_a_noop_without_socket() -> None:
    n = SdNotifier(notify_socket="")
    assert not n.enabled and n.notify("WATCHDOG=1") is False
    n.close()
