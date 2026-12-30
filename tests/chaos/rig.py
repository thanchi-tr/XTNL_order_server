"""Chaos / integration rig for the single-PC engine (owner request 2026-12-31: "do 4 rounds of integration and chaos
testing; ensure the order server is self recoverable").

It drives a THROWAWAY stack (`deploy/chaos/docker-compose.chaos.yml`, compose project `xtnl-chaos`, PostgreSQL
127.0.0.1:55533, Redis 56480, etcd 52480) and the real engine with the mock broker, started through the real
engine-level supervisor `deploy/local/run-local.ps1` under an outer loop that mirrors `deploy/local/start-xtnl.ps1`'s
retry policy (a run that ends with any code but 0 / 78 is retried after 60 s, doubling to 900 s, reset after a run of
10 min). `start-xtnl.ps1` itself cannot run beside the live one (one global mutex, one log directory).

Safety: the engine's environment is rebuilt from scratch: every `XTNL_*`, broker, DSN and Redis variable inherited
from the Windows User environment is dropped (no broker credential, no alert channel, no dead-man token), then the
chaos settings are set: `BROKER_ENV=sandbox`, `XTNL_USE_MOCK_BROKER=1`, `XTNL_ADAPTERS=mock`. The live stack
(`xtnl-local`) and its engine are never touched. Pages land in the chaos database's `notification_outbox` and are
never sent (no channel is configured).
"""
from __future__ import annotations

import asyncio
import ctypes
import ctypes.wintypes as wt
import json
import os
import re
import subprocess
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import asyncpg
import httpx
import redis.asyncio as aioredis

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ROOT / "deploy" / "chaos" / "docker-compose.chaos.yml"
PROJECT = "xtnl-chaos"
OUT = ROOT / "var" / "chaos"
PG_DSN = "postgresql://xtnl:xtnl_chaos_only@127.0.0.1:55533/xtnl_chaos"
REDIS_URL = "redis://127.0.0.1:56480/0"
ETCD = "http://127.0.0.1:52480"
METRICS = "127.0.0.1:9474"
NODE = "chaos1"

#: Inherited names never passed to the chaos engine (prefixes): broker credentials, alert channels, dead-man,
#: DSNs, Redis, every engine setting (rebuilt below).
DROP_PREFIXES = ("XTNL_", "STONE_X_", "CTRADER_", "PEPPERSTONE_", "ORDER_SERVER", "REDIS_URL", "BROKER_ENV",
                 "RCLONE_", "B2_", "AWS_")

CHAOS_SETTINGS: dict[str, str] = {
    "XTNL_NODE_ID": NODE,
    "XTNL_ETCD_ENDPOINTS": f"{ETCD},{ETCD},{ETCD}",
    "ORDER_SERVER_DSN": PG_DSN,
    "REDIS_URL": REDIS_URL,
    "XTNL_LOG_LEVEL": "INFO",
    "XTNL_LOG_FORMAT": "json",
    "XTNL_METRICS_ADDR": METRICS,
    "XTNL_DEV_SKIP_CLOCK_CHECK": "1",          # the drills test recovery, not this PC's clock
    "BROKER_ENV": "sandbox",
    "XTNL_USE_MOCK_BROKER": "1",
    "XTNL_ADAPTERS": "mock",
    "XTNL_SINGLE_PC": "1",
    "XTNL_UPTIME_PING_S": "60",
    "XTNL_CATCHUP_OVERLAP_S": "300",
    "XTNL_CATCHUP_FIRST_RUN_DAYS": "1",
    "XTNL_MIGRATIONS_ACCEPTED_UPTO": "21",     # the live PC's level
    "XTNL_OVERSEE_STOP_AT_ENTRY": "1",
    "STONE_X_STOP_LIMIT_HISTORY": "1",
    "STONE_X_HISTORY_PAGING_CONFIRMED": "1",
}


def chaos_env() -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith(DROP_PREFIXES)}
    env.update(CHAOS_SETTINGS)
    env["XTNL_SPILL_PATH"] = str(OUT / "dlq_spill.jsonl")
    return env


def env_file() -> Path:
    """The `-EnvFile` for run-local.ps1 (the same settings; run-local loads it into its own process)."""
    OUT.mkdir(parents=True, exist_ok=True)
    p = OUT / "chaos.env"
    lines = [f"{k}={v}" for k, v in CHAOS_SETTINGS.items()] + [f"XTNL_SPILL_PATH={OUT / 'dlq_spill.jsonl'}"]
    p.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return p


# ---------------------------------------------------------------------------------------------------- docker
def compose(*args: str, timeout: float = 300) -> str:
    r = subprocess.run(["docker", "compose", "-f", str(COMPOSE), *args], capture_output=True, text=True,
                       timeout=timeout)
    return (r.stdout + r.stderr).strip()


def docker(*args: str, timeout: float = 120) -> str:
    r = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout)
    return (r.stdout + r.stderr).strip()


def container(service: str) -> str:
    return f"{PROJECT}-{service}-1"


def stack_up() -> str:
    return compose("up", "-d", "--wait")


def stack_reset() -> str:
    """Drop the chaos stack's data and start it empty (only the chaos project; never xtnl-local)."""
    assert PROJECT == "xtnl-chaos"
    out = compose("down", "-v")
    return out + "\n" + stack_up()


def migrate() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    r = subprocess.run([str(ROOT / ".venv" / "Scripts" / "python.exe"), "-m", "src.db.migrate"], cwd=ROOT,
                       env=chaos_env(), capture_output=True, text=True, timeout=600)
    (OUT / "migrate.log").write_text(r.stdout + r.stderr, encoding="utf-8")
    return r.returncode


# ---------------------------------------------------------------------------------------------------- processes
TH32CS_SNAPPROCESS = 0x2


class PROCESSENTRY32W(ctypes.Structure):
    _fields_ = [("dwSize", wt.DWORD), ("cntUsage", wt.DWORD), ("th32ProcessID", wt.DWORD),
                ("th32DefaultHeapID", ctypes.c_size_t), ("th32ModuleID", wt.DWORD), ("cntThreads", wt.DWORD),
                ("th32ParentProcessID", wt.DWORD), ("pcPriClassBase", ctypes.c_long), ("dwFlags", wt.DWORD),
                ("szExeFile", ctypes.c_wchar * 260)]


def process_table() -> list[tuple[int, int, str]]:
    """(pid, parent pid, exe name) of every process."""
    k32 = ctypes.windll.kernel32
    snap = k32.CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0)
    out: list[tuple[int, int, str]] = []
    entry = PROCESSENTRY32W()
    entry.dwSize = ctypes.sizeof(PROCESSENTRY32W)
    ok = k32.Process32FirstW(snap, ctypes.byref(entry))
    while ok:
        out.append((entry.th32ProcessID, entry.th32ParentProcessID, entry.szExeFile.lower()))
        ok = k32.Process32NextW(snap, ctypes.byref(entry))
    k32.CloseHandle(snap)
    return out


PROCESS_QUERY_LIMITED_INFORMATION = 0x1000


def created_at(pid: int) -> int | None:
    """The process's creation time (FILETIME ticks), or None if it cannot be read (gone, or access denied)."""
    k32 = ctypes.windll.kernel32
    h = k32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
    if not h:
        return None
    try:
        c, e, k, u = (wt.FILETIME() for _ in range(4))
        if not k32.GetProcessTimes(h, ctypes.byref(c), ctypes.byref(e), ctypes.byref(k), ctypes.byref(u)):
            return None
        return (c.dwHighDateTime << 32) | c.dwLowDateTime
    finally:
        k32.CloseHandle(h)


def descendants(root: int) -> list[tuple[int, int, str]]:
    """Every process under `root`. A child counts only if it was created after its parent: Windows keeps a dead
    parent's pid in its children and reuses pids, so a pid match alone could pull in an unrelated process (the live
    engine included) for taskkill / NtSuspendProcess. Final review, chaos rounds."""
    table = process_table()
    kids: dict[int, list[tuple[int, int, str]]] = {}
    for row in table:
        kids.setdefault(row[1], []).append(row)
    out: list[tuple[int, int, str]] = []
    root_t = created_at(root)
    if root_t is None:
        return out
    stack = [(root, root_t)]
    while stack:
        parent, parent_t = stack.pop()
        for row in kids.get(parent, []):
            t = created_at(row[0])
            if t is None or t < parent_t:
                continue
            out.append(row)
            stack.append((row[0], t))
    return out


PROCESS_SUSPEND_RESUME = 0x0800


def _suspend(pid: int, resume: bool) -> None:
    k32, nt = ctypes.windll.kernel32, ctypes.windll.ntdll
    h = k32.OpenProcess(PROCESS_SUSPEND_RESUME, False, pid)
    if not h:
        return
    try:
        (nt.NtResumeProcess if resume else nt.NtSuspendProcess)(h)
    finally:
        k32.CloseHandle(h)


def _hidden() -> subprocess.STARTUPINFO:
    """A hidden window for run-local.ps1's own console (stop-xtnl.ps1's Ctrl+C attaches to it, as on the PC)."""
    si = subprocess.STARTUPINFO()
    si.dwFlags |= subprocess.STARTF_USESHOWWINDOW
    si.wShowWindow = 0   # SW_HIDE
    return si


def _set_event() -> threading.Event:
    e = threading.Event()
    e.set()
    return e


# ---------------------------------------------------------------------------------------------------- supervisor
@dataclass
class Supervisor:
    """`run-local.ps1 -EnvFile chaos.env` under an outer loop with start-xtnl.ps1's retry policy."""

    log_path: Path
    retry_first_s: float = 60.0
    retry_max_s: float = 900.0
    lines: deque[str] = field(default_factory=lambda: deque(maxlen=20000))
    exits: list[tuple[float, int]] = field(default_factory=list)
    proc: subprocess.Popen[str] | None = None
    _stop: threading.Event = field(default_factory=threading.Event)
    _reading: threading.Event = field(default_factory=lambda: _set_event())
    _thread: threading.Thread | None = None
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def start(self) -> None:
        self._thread = threading.Thread(target=self._loop, name="chaos-supervisor", daemon=True)
        self._thread.start()

    def _loop(self) -> None:
        delay = self.retry_first_s
        envf = env_file()
        with self.log_path.open("a", encoding="utf-8") as log:
            while not self._stop.is_set():
                started = time.monotonic()
                self.note(log, f"[rig] starting run-local.ps1 (retry delay {delay:.0f} s)")
                self.proc = subprocess.Popen(
                    ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
                     str(ROOT / "deploy" / "local" / "run-local.ps1"), "-EnvFile", str(envf)],
                    cwd=ROOT, env=chaos_env(), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                    encoding="utf-8", errors="replace", creationflags=subprocess.CREATE_NEW_CONSOLE,
                    startupinfo=_hidden())
                assert self.proc.stdout is not None
                for line in self.proc.stdout:
                    self._reading.wait()          # cleared by stall_output(): the pipe fills, the engine's writes block
                    self.note(log, line.rstrip("\n"))
                code = self.proc.wait()
                self.exits.append((time.time(), code))
                self.note(log, f"[rig] run-local.ps1 ended (exit {code})")
                if self._stop.is_set() or code in (0, 78):
                    self.note(log, f"[rig] supervisor chain ends (exit {code}): start-xtnl.ps1 would stop here")
                    return
                if time.monotonic() - started >= 600:
                    delay = self.retry_first_s
                self.note(log, f"[rig] retrying in {delay:.0f} s (start-xtnl.ps1 policy)")
                if self._stop.wait(delay):
                    return
                delay = min(delay * 2, self.retry_max_s)

    def note(self, log: Any, line: str) -> None:
        stamp = time.strftime("%H:%M:%S")
        with self._lock:
            self.lines.append(line)
            log.write(f"{stamp} {line}\n")
            log.flush()

    def alive(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def engine_pids(self) -> list[int]:
        """The python processes under run-local.ps1 (the venv launcher and the engine)."""
        if self.proc is None or self.proc.poll() is not None:
            return []
        return [pid for pid, _pp, exe in descendants(self.proc.pid) if exe == "python.exe"]

    def kill_engine(self) -> list[int]:
        """Hard kill (like a crash / Task Manager End task): the topmost python under run-local.ps1, with its tree."""
        pids = self.engine_pids()
        if pids:
            subprocess.run(["taskkill", "/PID", str(pids[0]), "/T", "/F"], capture_output=True)
        return pids

    def suspend_engine(self, seconds: float) -> None:
        """Freeze every engine thread (a PC stall / sleep as the process sees it), then resume."""
        pids = self.engine_pids()
        for p in pids:
            _suspend(p, resume=False)
        try:
            time.sleep(seconds)
        finally:
            for p in pids:
                _suspend(p, resume=True)

    def stall_output(self, seconds: float) -> None:
        """Stop reading the engine's stdout/stderr pipe (a stalled console / log pump, as start-xtnl.ps1's can be)."""
        self._reading.clear()
        try:
            time.sleep(seconds)
        finally:
            self._reading.set()

    def kill_supervisor(self) -> None:
        """Kill run-local.ps1 and the engine (a console closed / logoff); the outer loop decides what follows."""
        if self.proc is not None and self.proc.poll() is None:
            subprocess.run(["taskkill", "/PID", str(self.proc.pid), "/T", "/F"], capture_output=True)

    def stop(self, timeout: float = 90) -> None:
        """Clean stop: Ctrl+C to the run-local.ps1 console group (as stop-xtnl.ps1 does), then a kill."""
        self._stop.set()
        p = self.proc
        if p is not None and p.poll() is None:
            try:
                subprocess.run(["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
                                str(ROOT / "deploy" / "local" / "send-ctrl-c.ps1"), "-TargetPid", str(p.pid)],
                               capture_output=True, timeout=30, creationflags=subprocess.CREATE_NEW_CONSOLE,
                               startupinfo=_hidden())
            except Exception:
                pass
            try:
                p.wait(timeout)
            except subprocess.TimeoutExpired:
                subprocess.run(["taskkill", "/PID", str(p.pid), "/T", "/F"], capture_output=True)
        if self._thread is not None:
            self._thread.join(10)

    def grep(self, pattern: str, since_index: int = 0) -> list[str]:
        rx = re.compile(pattern)
        with self._lock:
            snap = list(self.lines)
        return [ln for ln in snap[since_index:] if rx.search(ln)]

    def mark(self) -> int:
        with self._lock:
            return len(self.lines)


# ---------------------------------------------------------------------------------------------------- probes
@dataclass
class Health:
    role: str | None = None
    epoch: str | None = None
    boot_id: str | None = None
    halt_state: str | None = None
    sweep_age_s: float | None = None
    safe_hold: bool | None = None
    open_terms: int | None = None
    errors: list[str] = field(default_factory=list)

    @property
    def leader(self) -> bool:
        return self.role == "LEADER"

    @property
    def gate_ready(self) -> bool:
        """SM8 READY for this term: `redis:boot_id` written and `halt:state` present."""
        return bool(self.boot_id) and self.halt_state is not None


ROLE_RX = re.compile(r'^xtnl_node_role\{[^}]*role="([A-Z_]+)"[^}]*\}\s+1(?:\.0)?\s*$', re.M)
SWEEP_RX = re.compile(r"^xtnl_risksweep_oldest_pass_age_seconds(?:\{[^}]*\})?\s+([0-9.eE+-]+)\s*$", re.M)


async def probe() -> Health:
    h = Health()
    try:
        async with httpx.AsyncClient(timeout=2.0) as c:
            text = (await c.get(f"http://{METRICS}/metrics")).text
        m = ROLE_RX.search(text)
        h.role = m.group(1) if m else None
        ages = [float(x) for x in SWEEP_RX.findall(text)]
        h.sweep_age_s = max(ages) if ages else None
    except Exception as e:
        h.errors.append(f"metrics: {type(e).__name__}")
    try:
        r = aioredis.from_url(REDIS_URL, socket_timeout=2, socket_connect_timeout=2)
        try:
            if await r.exists("redis:boot_id"):
                kind = (await r.type("redis:boot_id")).decode()
                b = await r.get("redis:boot_id") if kind == "string" else None
                h.boot_id = b.decode() if b else kind
            h.halt_state = (await r.type("halt:state")).decode() if await r.exists("halt:state") else None
        finally:
            await r.aclose()
    except Exception as e:
        h.errors.append(f"redis: {type(e).__name__}")
    try:
        conn = await asyncpg.connect(PG_DSN, timeout=3)
        try:
            h.epoch = str(await conn.fetchval("SELECT epoch FROM engine_epoch LIMIT 1"))
            h.open_terms = int(await conn.fetchval("SELECT count(*) FROM leader_terms WHERE ended_at IS NULL"))
            cols = {r[0] for r in await conn.fetch(
                "SELECT column_name FROM information_schema.columns WHERE table_name='cluster_state'")}
            if "safe_hold" in cols:
                h.safe_hold = bool(await conn.fetchval("SELECT bool_or(safe_hold) FROM cluster_state"))
        finally:
            await conn.close()
    except Exception as e:
        h.errors.append(f"pg: {type(e).__name__}")
    return h


async def pg_rows(sql: str, *args: Any) -> list[asyncpg.Record]:
    conn = await asyncpg.connect(PG_DSN, timeout=3)
    try:
        return list(await conn.fetch(sql, *args))
    finally:
        await conn.close()


async def wait_for(pred: Any, timeout: float, every: float = 1.0) -> tuple[bool, float, Health]:
    """Poll `probe()` until `pred(health)`; (ok, seconds waited, last health)."""
    t0 = time.monotonic()
    h = await probe()
    while not pred(h):
        if time.monotonic() - t0 > timeout:
            return False, time.monotonic() - t0, h
        await asyncio.sleep(every)
        h = await probe()
    return True, time.monotonic() - t0, h


def recovered(h: Health) -> bool:
    return h.leader and h.gate_ready and not h.safe_hold


async def pages_since(t_ms: int) -> list[str]:
    rows = await pg_rows("SELECT severity, subject FROM notification_outbox WHERE created_at_ms >= $1 "
                         "ORDER BY created_at_ms", t_ms)
    return [f"{r['severity']} {r['subject']}" for r in rows]


def dump(name: str, obj: Any) -> Path:
    OUT.mkdir(parents=True, exist_ok=True)
    p = OUT / name
    p.write_text(json.dumps(obj, indent=2, default=str), encoding="utf-8")
    return p
