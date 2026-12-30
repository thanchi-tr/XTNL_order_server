"""Chaos rounds against the isolated rig (tests/chaos/rig.py; never the live stack).

    .venv\\Scripts\\python.exe tests\\chaos\\run_chaos.py --round 1 [--only NAME,NAME] [--fresh]

Each scenario: wait until the engine is recovered (LEADER, `redis:boot_id` written, `halt:state` present, no
SAFE_HOLD), inject one fault, then measure whether and how fast it is recovered again with no operator action, which
pages it raised (the chaos outbox; nothing is sent) and how the supervisors ended. The result goes to
var/chaos/round-<N>.json and a short table on stdout.
"""
from __future__ import annotations

import argparse
import asyncio
import random
import subprocess
import sys
import time
from collections.abc import Awaitable, Callable
from dataclasses import asdict, dataclass, field
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from tests.chaos import rig  # noqa: E402


@dataclass
class Result:
    name: str
    fault: str
    budget_s: float
    recovered: bool = False
    recovery_s: float | None = None
    exits: list[int] = field(default_factory=list)
    pages: list[str] = field(default_factory=list)
    hard_exits: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    final: dict[str, object] = field(default_factory=dict)
    after_hold_s: float | None = None
    """Recovered only after the anti-flap brake (SAFE_HOLD, by design) auto-resumed: seconds from the fault."""

    @property
    def verdict(self) -> str:
        if self.name == "etcd_data_loss":
            # by design (operations.md s2): a new cluster_id fences until an operator adopts it; safe = no leader,
            # gate closed (no redis:boot_id for a new term)
            fenced = self.final.get("role") != "LEADER" and not self.final.get("boot_id")
            return "SAFE_FAIL" if fenced else "FAIL"
        if int(str(self.final.get("open_terms") or 0)) > 1:
            return "FAIL"           # two open leader terms: the epoch fence was not single-writer
        if self.recovered:
            return "PASS"
        return "PASS_AFTER_HOLD" if self.after_hold_s is not None else "FAIL"


Fault = Callable[[rig.Supervisor, Result], Awaitable[None]]


async def _sleep(s: float) -> None:
    await asyncio.sleep(s)


# ---------------------------------------------------------------------------------------------------- faults
async def engine_kill(sup: rig.Supervisor, r: Result) -> None:
    r.notes.append(f"killed {sup.kill_engine()}")


async def engine_kill_twice(sup: rig.Supervisor, r: Result) -> None:
    r.notes.append(f"killed {sup.kill_engine()}")
    ok, s, _ = await rig.wait_for(lambda h: h.leader, 400)
    r.notes.append(f"leader again after {s:.0f} s ({ok}); killing again")
    r.notes.append(f"killed {sup.kill_engine()}")


async def supervisor_kill(sup: rig.Supervisor, r: Result) -> None:
    sup.kill_supervisor()
    r.notes.append("run-local.ps1 and its engine killed (console closed / log-off of that console)")


async def freeze(seconds: float) -> Fault:
    async def f(sup: rig.Supervisor, r: Result) -> None:
        await asyncio.to_thread(sup.suspend_engine, seconds)
        r.notes.append(f"engine frozen {seconds} s")
    return f


def container_action(service: str, action: str, hold_s: float = 0.0) -> Fault:
    async def f(sup: rig.Supervisor, r: Result) -> None:
        c = rig.container(service)
        if action == "pause":
            r.notes.append(rig.docker("pause", c))
            await _sleep(hold_s)
            r.notes.append(rig.docker("unpause", c))
        elif action == "stop":
            r.notes.append(rig.docker("stop", "-t", "5", c))
            await _sleep(hold_s)
            r.notes.append(rig.docker("start", c))
        elif action == "kill":
            r.notes.append(rig.docker("kill", c))
            await _sleep(hold_s)
            r.notes.append(rig.docker("start", c))
        elif action == "restart":
            r.notes.append(rig.docker("restart", "-t", "5", c))
        else:
            raise ValueError(action)
    return f


def repeat_freeze(seconds: float, times: int, gap_s: float) -> Fault:
    async def f(sup: rig.Supervisor, r: Result) -> None:
        for i in range(times):
            await asyncio.to_thread(sup.suspend_engine, seconds)
            r.notes.append(f"engine frozen {seconds} s ({i + 1}/{times})")
            await _sleep(gap_s)
    return f


def docker_pause_all(hold_s: float) -> Fault:
    async def f(sup: rig.Supervisor, r: Result) -> None:
        names = [rig.container(s) for s in ("postgres", "redis", "etcd")]
        r.notes.append(rig.docker("pause", *names))
        await _sleep(hold_s)
        r.notes.append(rig.docker("unpause", *names))
    return f


async def etcd_and_pg_down(sup: rig.Supervisor, r: Result) -> None:
    names = [rig.container("etcd"), rig.container("postgres")]
    r.notes.append(rig.docker("stop", "-t", "2", *names))
    await _sleep(45)
    r.notes.append(rig.docker("start", *names))


async def log_pipe_stall(sup: rig.Supervisor, r: Result) -> None:
    await asyncio.to_thread(sup.stall_output, 45)
    r.notes.append("engine output pipe not read for 45 s")


async def redis_oom(sup: rig.Supervisor, r: Result) -> None:
    """Fill the engine Redis to its maxmemory (noeviction) from another database, hold 60 s, then free it."""
    c = rig.container("redis")
    script = ("local n=0; while true do local ok=pcall(redis.call,'SET','junk:'..n,string.rep('x',1048576)); "
              "if not ok then break end; n=n+1; if n>400 then break end end; return n")
    r.notes.append("filled MB: " + rig.docker("exec", c, "redis-cli", "-n", "3", "EVAL", script, "0"))
    await _sleep(60)
    r.notes.append(rig.docker("exec", c, "redis-cli", "-n", "3", "FLUSHDB"))


async def kill_during_leader_init(sup: rig.Supervisor, r: Result) -> None:
    mark = sup.mark()
    r.notes.append(f"killed {sup.kill_engine()}")
    t0 = time.monotonic()
    while time.monotonic() - t0 < 120:
        if sup.grep(r"CANDIDATE -> LEADER_INIT", mark):
            r.notes.append(f"killed in LEADER_INIT {sup.kill_engine()}")
            return
        await _sleep(0.2)
    r.notes.append("LEADER_INIT not seen within 120 s")


async def pg_terminate_x5(sup: rig.Supervisor, r: Result) -> None:
    for _ in range(5):
        await pg_terminate_backends(sup, r)
        await _sleep(5)


async def etcd_data_loss(sup: rig.Supervisor, r: Result) -> None:
    """etcd loses its data (a new cluster_id). By design (operations.md s2) the engine FENCES and waits for the
    operator's adoption; this checks it fails safe: gate closed, no restart storm, one critical alert."""
    c = rig.container("etcd")
    r.notes.append(rig.docker("rm", "-f", c))
    r.notes.append(rig.docker("volume", "rm", "-f", f"{rig.PROJECT}_xtnl_chaos_etcd"))
    r.notes.append(rig.compose("up", "-d", "--wait", "etcd"))


async def redis_flush(sup: rig.Supervisor, r: Result) -> None:
    r.notes.append(rig.docker("exec", rig.container("redis"), "redis-cli", "FLUSHDB"))


async def all_containers_restart(sup: rig.Supervisor, r: Result) -> None:
    """Like a Docker Desktop restart: every service of the stack goes down and comes back."""
    r.notes.append(rig.compose("restart", "-t", "5"))


async def pg_terminate_backends(sup: rig.Supervisor, r: Result) -> None:
    sql = ("SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity "
           "WHERE datname = 'xtnl_chaos' AND pid <> pg_backend_pid()")
    r.notes.append(rig.docker("exec", rig.container("postgres"), "psql", "-U", "xtnl", "-d", "xtnl_chaos", "-tAc", sql))


async def etcd_and_engine(sup: rig.Supervisor, r: Result) -> None:
    """Two faults at once: etcd down while the engine is killed."""
    c = rig.container("etcd")
    r.notes.append(rig.docker("stop", "-t", "2", c))
    r.notes.append(f"killed {sup.kill_engine()}")
    await _sleep(20)
    r.notes.append(rig.docker("start", c))


async def flap_redis(sup: rig.Supervisor, r: Result) -> None:
    """Redis bouncing: three restarts 20 s apart (the gate must close and SM8 rebuild each time)."""
    for i in range(3):
        r.notes.append(rig.docker("restart", "-t", "1", rig.container("redis")))
        await _sleep(20)


def pc_sleep(hold_s: float) -> Fault:
    """A PC sleep / hibernate: the engine and every container of the stack frozen together, then thawed."""
    async def f(sup: rig.Supervisor, r: Result) -> None:
        names = [rig.container(s) for s in ("postgres", "redis", "etcd")]
        r.notes.append(rig.docker("pause", *names))
        await asyncio.to_thread(sup.suspend_engine, hold_s)
        r.notes.append(rig.docker("unpause", *names))
        r.notes.append(f"engine and containers frozen {hold_s} s")
    return f


def soak(n: int, seed: int) -> Fault:
    """n faults drawn at random (seeded, so a run can be repeated) and fired 20-90 s apart, without waiting for the
    engine to recover in between: faults land in STARTING, LEADER_INIT, SM8 and catch-up, not only in steady state."""
    async def f(sup: rig.Supervisor, r: Result) -> None:
        pool: list[tuple[str, Fault]] = [
            ("engine_kill", engine_kill),
            ("engine_freeze_6s", await freeze(6)),
            ("redis_restart", container_action("redis", "restart")),
            ("redis_flush", redis_flush),
            ("pg_terminate", pg_terminate_backends),
            ("pg_restart", container_action("postgres", "restart")),
            ("pg_pause_10s", container_action("postgres", "pause", 10)),
            ("etcd_restart", container_action("etcd", "restart")),
            ("etcd_pause_6s", container_action("etcd", "pause", 6)),
            ("redis_down_20s", container_action("redis", "stop", 20)),
        ]
        rnd = random.Random(seed)
        for i in range(n):
            name, fault = rnd.choice(pool)
            t = time.monotonic()
            await fault(sup, r)
            h = await rig.probe()
            r.notes.append(f"{i + 1}/{n} {name} ({time.monotonic() - t:.0f} s) then role {h.role}")
            print(f"    soak {i + 1}/{n}: {name}; role {h.role}", flush=True)
            await _sleep(rnd.uniform(20, 90))
    return f


# ---------------------------------------------------------------------------------------------------- scenarios
async def scenarios() -> list[tuple[str, str, float, Fault]]:
    return [
        ("engine_kill", "engine process killed (crash / End task)", 420, engine_kill),
        ("engine_freeze_5s", "whole engine frozen 5 s (PC stall)", 120, await freeze(5)),
        ("engine_freeze_20s", "whole engine frozen 20 s (longer than the 15 s lease TTL)", 300, await freeze(20)),
        ("redis_flush", "engine Redis FLUSHDB (data loss)", 120, redis_flush),
        ("redis_restart", "engine Redis restarted (in-memory: all keys lost)", 120,
         container_action("redis", "restart")),
        ("redis_down_60s", "engine Redis stopped 60 s", 300, container_action("redis", "stop", 60)),
        ("pg_terminate", "every PostgreSQL backend of the engine terminated", 180, pg_terminate_backends),
        ("pg_restart", "PostgreSQL restarted", 300, container_action("postgres", "restart")),
        ("pg_down_60s", "PostgreSQL stopped 60 s", 420, container_action("postgres", "stop", 60)),
        ("pg_pause_20s", "PostgreSQL frozen 20 s (no answers, sockets open)", 300,
         container_action("postgres", "pause", 20)),
        ("etcd_restart", "etcd restarted (data kept)", 300, container_action("etcd", "restart")),
        ("etcd_pause_20s", "etcd frozen 20 s (lease cannot be renewed)", 400, container_action("etcd", "pause", 20)),
        ("etcd_down_60s", "etcd stopped 60 s", 420, container_action("etcd", "stop", 60)),
        ("docker_restart_all", "every container restarted at once (Docker Desktop restart)", 420,
         all_containers_restart),
        ("etcd_down_and_engine_kill", "etcd down 20 s and the engine killed at the same time", 480, etcd_and_engine),
        ("redis_flap", "Redis restarted 3 times, 20 s apart", 240, flap_redis),
        ("engine_kill_twice", "engine killed, and killed again right after it leads", 600, engine_kill_twice),
        ("supervisor_kill", "run-local.ps1 killed with the engine (its console closed)", 1200, supervisor_kill),
        # round 2
        ("engine_freeze_4s_x3", "engine frozen 4 s three times, 20 s apart (a busy PC)", 180,
         repeat_freeze(4, 3, 20)),
        ("etcd_pause_8s", "etcd frozen 8 s (inside the 12 s fence budget)", 120, container_action("etcd", "pause", 8)),
        ("pg_down_180s", "PostgreSQL stopped 3 min (spill path)", 600, container_action("postgres", "stop", 180)),
        ("docker_pause_all_30s", "every container frozen 30 s (Docker Desktop hang)", 480, docker_pause_all(30)),
        ("etcd_and_pg_down_45s", "etcd and PostgreSQL stopped together 45 s", 480, etcd_and_pg_down),
        # round 3
        ("log_pipe_stall_45s", "engine log pipe not read for 45 s (stalled console / log pump)", 180,
         log_pipe_stall),
        ("redis_oom_60s", "engine Redis full (maxmemory, noeviction) for 60 s", 240, redis_oom),
        ("kill_during_leader_init", "engine killed, then killed again inside LEADER_INIT", 480,
         kill_during_leader_init),
        ("pg_terminate_x5", "PostgreSQL backends terminated 5 times, 5 s apart", 240, pg_terminate_x5),
        # round 4
        ("pc_sleep_90s", "PC sleep: the engine and every container frozen 90 s together", 480, pc_sleep(90)),
        ("soak_12_faults", "12 random faults 20-90 s apart, not waiting for recovery (seed 4)", 900, soak(12, 4)),
        # last: it leaves etcd on a new cluster_id that only an operator adopts
        ("etcd_data_loss", "etcd data lost: new cluster_id (expected: FENCED, operator adoption)", 240,
         etcd_data_loss),
    ]


async def run_one(sup: rig.Supervisor, name: str, fault_text: str, budget: float, fault: Fault) -> Result:
    r = Result(name, fault_text, budget)
    ok, s, h = await rig.wait_for(rig.recovered, 600)
    if not ok:
        r.notes.append(f"precondition: not recovered after {s:.0f} s: {h}")
        r.final = asdict(h)
        return r
    await asyncio.sleep(5)
    mark = sup.mark()
    n_exits = len(sup.exits)
    t0_ms = int(time.time() * 1000)
    t0 = time.monotonic()
    print(f"--- {name}: {fault_text}", flush=True)
    await fault(sup, r)
    await asyncio.sleep(3)          # let the fault take effect before probing
    ok, _s, h = await rig.wait_for(rig.recovered, budget)
    r.recovered = ok
    r.recovery_s = round(time.monotonic() - t0, 1) if ok else None
    if not ok and h.safe_hold:
        # the anti-flap brake (operations.md s4) held it: on the single PC it auto-resumes after its cool-down
        ok2, _s2, h = await rig.wait_for(rig.recovered, 3700)
        r.after_hold_s = round(time.monotonic() - t0, 1) if ok2 else None
    r.final = asdict(h)
    r.exits = [c for _t, c in sup.exits[n_exits:]]
    r.hard_exits = [ln[-160:] for ln in sup.grep(r"HARD EXIT|hard exit \(code|\[rig\]", mark)]
    try:
        r.pages = await rig.pages_since(t0_ms)
    except Exception as e:
        r.notes.append(f"pages unreadable: {type(e).__name__}")
    if not sup.alive():
        r.notes.append("SUPERVISOR CHAIN ENDED: nothing restarts the engine (start-xtnl.ps1 would stop too)")
    print(f"    {r.verdict} recovery={r.recovery_s} s after_hold={r.after_hold_s} exits={r.exits} pages={len(r.pages)} final_role={h.role}",
          flush=True)
    return r


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--round", type=int, required=True)
    ap.add_argument("--only", default="")
    ap.add_argument("--fresh", action="store_true", help="drop the chaos stack's data first")
    args = ap.parse_args()
    only = {x for x in args.only.split(",") if x}
    print(rig.stack_reset() if args.fresh else rig.stack_up(), flush=True)
    if rig.migrate() != 0:
        raise SystemExit("migrate failed: var/chaos/migrate.log")
    log = rig.OUT / f"round-{args.round}.log"
    sup = rig.Supervisor(log)
    sup.start()
    results: list[Result] = []
    try:
        for name, text, budget, fault in await scenarios():
            if only and name not in only:
                continue
            if not sup.alive():
                # the chain ended in the previous scenario; start it again (as a log-on would) and say so
                results[-1].notes.append("rig restarted the supervisor chain for the next scenario")
                sup = rig.Supervisor(log)
                sup.start()
            results.append(await run_one(sup, name, text, budget, fault))
            rig.dump(f"round-{args.round}.json", [asdict(x) | {"verdict": x.verdict} for x in results])
    finally:
        sup.kill_supervisor()
        sup.stop(timeout=5)
        print(rig.compose("stop"), flush=True)     # the throwaway stack never outlives a round
    print("\nscenario                    verdict          recovery_s  after_hold  exits         pages")
    for x in results:
        print(f"{x.name:<28}{x.verdict:<17}{str(x.recovery_s):<12}{str(x.after_hold_s):<12}{str(x.exits):<14}"
              f"{len(x.pages)}")
    print(f"\nreport: {rig.OUT / f'round-{args.round}.json'}")


if __name__ == "__main__":
    asyncio.run(main())
