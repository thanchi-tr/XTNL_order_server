"""Single-PC supervisor chain (operations.md s17 "Self-healing start"; docs/runbooks/single-pc-autostart.md).

Task 'XTNL engine' -> start-xtnl.ps1 -> run-local.ps1 -> engine. The task has a second, 5-min watchdog trigger
(IgnoreNew: it only relaunches an ended chain); a deliberate stop holds through stop-xtnl.ps1's stop marker until
the next log-on or a documented start (each removes the marker first); the down-time ALERT counts from the end of
the last long engine run (no false ALERT when a long run ends); a configuration stop's ALERT repeats at most
hourly, and while it stands unchanged (fingerprint) a relaunch exits 78 quietly (review C3); no second chain starts
beside an orphaned engine from this folder (C1); run-local.ps1's restart-loop ALERT counts hard exits and crashes
together (C2). Text checks, plus stubbed copies of the scripts run in a temporary folder with Windows PowerShell: never
the task, Docker, a database or the engine (the mutex name is replaced, so a running engine is never seen).
"""
from __future__ import annotations

import datetime as dt
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

from tests.deploy.test_home_ups_watch import STATE_MARKER, STUBS as UPS_STUBS
from tests.deploy.test_single_pc_autostart import _code_lines, _script

ROOT = Path(__file__).resolve().parents[2]
LOCAL = ROOT / "deploy" / "local"
RUNBOOK = ROOT / "docs" / "runbooks" / "single-pc-autostart.md"
MARKER = "var\\logs\\start-xtnl.stopped"
REMOVE = "Remove-Item -LiteralPath var\\logs\\start-xtnl.stopped -ErrorAction SilentlyContinue"
KILLED = 1073807364          # 0x40010004: the console / session was closed
POWERSHELL = shutil.which("powershell.exe") or shutil.which("powershell")
needs_powershell = pytest.mark.skipif(POWERSHELL is None or os.name != "nt", reason="Windows PowerShell not available")
MAIN_MARKER = "try {\n    Invoke-Main\n"

# Injected right before the main block of a copy of start-xtnl.ps1. Always: a test-only mutex (never the live
# engine's Global\XTNL-engine-start). SIM_NO_LOGON: the log-on time is unreadable. SIM_LOOP: Invoke-Main runs only
# the retry loop and each attempt is "minutes:exit code:engine started (1/0)"; time is shifted, sleeps are no-ops.
START_STUBS = r"""
$MutexName = 'Local\XTNL-engine-start-test-' + $PID
if ($env:SIM_NO_LOGON) { function Get-LogonStart { return $null } }
if ($env:SIM_LOOP) {
    $script:SimShift = 0.0
    $script:SimRuns = @($env:SIM_LOOP -split ',')
    $script:SimI = 0
    function Get-Date { return [DateTime]::Now.AddMinutes($script:SimShift) }
    function Start-Sleep { param([int]$Seconds, [int]$Milliseconds) }
    function Invoke-Attempt {
        if ($script:SimI -ge $script:SimRuns.Count) { $script:ExitCode = 0; return }
        $r = $script:SimRuns[$script:SimI].Split(':')
        $script:SimI++
        if ($r[2] -eq '1') { $script:EngineStartedAt = Get-Date }
        $script:SimShift += [double]$r[0]
        $script:ExitCode = [int]$r[1]
    }
    function Invoke-Main { New-Item -ItemType Directory -Force -Path $LogDir | Out-Null; Invoke-RetryLoop }
}
if ($env:SIM_ORPHANS) {
    $script:SimOrphans = @($env:SIM_ORPHANS -split ',')
    $script:SimO = 0
    $script:SimD = 0
    function Start-Sleep { param([int]$Seconds, [int]$Milliseconds) }
    function Find-EngineOrphan {
        $v = ''
        if ($script:SimO -lt $script:SimOrphans.Count) { $v = $script:SimOrphans[$script:SimO] }
        $script:SimO++
        if ($v -eq '') { return $null }
        return [int]$v
    }
    function Wait-Docker {
        $script:SimD++
        Write-Log ('SIM docker wait {0}' -f $script:SimD)
        if ($script:SimD -ge [int]$env:SIM_DOCKER_END) { $script:NoRetry = $true }
        return $null
    }
    function Invoke-Main { New-Item -ItemType Directory -Force -Path $LogDir | Out-Null; Invoke-RetryLoop }
}
if ($env:SIM_FIND) {
    function Invoke-Main {
        New-Item -ItemType Directory -Force -Path $LogDir | Out-Null
        Write-Log ('SIM found [{0}]' -f (Find-EngineOrphan))
        $script:ExitCode = 0
    }
}
"""
# Replaces run-local.ps1's python with a function: --check-config passes, each engine run exits with the next code
# of SIM_CODES; sleeps are no-ops. Never a real engine.
RUN_LOCAL_PY = "$py = Join-Path $root '.venv\\Scripts\\python.exe'"
RUN_LOCAL_STUBS = r"""$py = 'Invoke-SimPy'
$script:SimCodes = @($env:SIM_CODES -split ',')
$script:SimI = 0
function Invoke-SimPy {
    if ($args -contains '--check-config') { $global:LASTEXITCODE = 0; return }
    $global:LASTEXITCODE = [int]$script:SimCodes[$script:SimI]
    $script:SimI++
}
function Start-Sleep { param([int]$Seconds, [int]$Milliseconds) }"""


def _install_start(tmp_path: Path) -> Path:
    local = tmp_path / "deploy" / "local"
    local.mkdir(parents=True, exist_ok=True)
    text = (LOCAL / "start-xtnl.ps1").read_text(encoding="utf-8")
    assert text.count(MAIN_MARKER) == 1
    path = local / "start-xtnl.ps1"
    path.write_text(text.replace(MAIN_MARKER, START_STUBS + "\n" + MAIN_MARKER), encoding="utf-8-sig")
    return path


def _ps(script: Path, *args: str, **sim: str) -> int:
    env = {k: v for k, v in os.environ.items() if not k.startswith("SIM_")}
    env.update(sim)
    assert POWERSHELL is not None
    out = subprocess.run([POWERSHELL, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(script), *args],
                         capture_output=True, text=True, timeout=120, env=env, check=False)
    return out.returncode


def _ps_out(script: Path, *args: str, **sim: str) -> tuple[int, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("SIM_")}
    env.update(sim)
    assert POWERSHELL is not None
    out = subprocess.run([POWERSHELL, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(script), *args],
                         capture_output=True, text=True, timeout=120, env=env, check=False)
    return out.returncode, out.stdout


def _log(tmp_path: Path) -> str:
    return "".join(p.read_text(encoding="utf-8") for p in sorted((tmp_path / "var" / "logs").glob("xtnl-*.log")))


def _run_start(tmp_path: Path, **sim: str) -> tuple[int, str]:
    code = _ps(_install_start(tmp_path), **sim)
    return code, _log(tmp_path)


def _write_marker(tmp_path: Path, name: str, text: str) -> Path:
    logs = tmp_path / "var" / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    path = logs / name
    path.write_text(text, encoding="utf-8")
    return path


def _function(code: str, name: str) -> str:
    start = code.index(f"function {name}")
    nxt = code.find("\nfunction ", start + 1)
    return code[start:] if nxt < 0 else code[start:nxt]


# ---------------------------------------------------------------------------------------------- text checks
def test_install_adds_the_watchdog_trigger_to_the_same_task() -> None:
    code = "\n".join(_code_lines(_script("install-autostart.ps1")))
    assert ("$watchdog = New-ScheduledTaskTrigger -Once -At (Get-Date).Date -RepetitionInterval "
            "(New-TimeSpan -Minutes 5)") in code
    assert "RepetitionDuration" not in code                  # no duration: it repeats indefinitely
    assert "-Trigger @($trigger, $watchdog)" in code and code.count("Register-ScheduledTask") == 1
    for kept in ("-MultipleInstances IgnoreNew", "-LogonType Interactive", "-RunLevel Limited", "-StartWhenAvailable",
                 "New-ScheduledTaskTrigger -AtLogOn -User $User", "$trigger.Delay = 'PT60S'"):
        assert kept in code, kept
    assert "$t.Triggers[1].Repetition" in code               # printed after the install
    start_now = code[code.index("if ($StartNow) {"):code.index("} else {", code.index("if ($StartNow) {"))]
    assert start_now.index("Remove-Item -LiteralPath $StopMarker") < start_now.index("Start-ScheduledTask")
    assert "$StopMarker = Join-Path $Root 'var\\logs\\start-xtnl.stopped'" in code
    for forbidden in ("-RunLevel Highest", "powercfg", "Set-ItemProperty"):
        assert forbidden not in code, forbidden


def test_exit_1073807364_has_a_meaning() -> None:
    code = "\n".join(_code_lines(_script("start-xtnl.ps1")))
    meaning = _function(code, "Get-ExitMeaning")
    assert f"{KILLED} {{ return 'killed: session ended or console closed (log-off, shutdown, restart)' }}" in meaning
    loop = _function(code, "Invoke-RetryLoop")
    assert "$ended = Get-Date" in loop
    assert "$downSince = $ended; $nextAlert = $ended.AddMinutes($AlertAfterMinutes)" in loop
    # the old reset that caused the false ALERT; only the orphan branch (an engine runs elsewhere) resets it
    branch = loop[loop.index("if ($code -eq 14) {"):loop.index("$ranMinutes = 0.0")]
    assert "$downSince = $null; $nextAlert = $null" not in loop.replace(branch, "")


def test_stop_hold_comes_right_after_the_mutex_and_before_anything_else() -> None:
    code = "\n".join(_code_lines(_script("start-xtnl.ps1")))
    main = _function(code, "Invoke-Main")
    at = [main.index(s) for s in ("System.Threading.Mutex", "if (-not $script:MutexOwned)", "if (Test-StopHold)",
                                  "start-xtnl starting", "WriteAllText($PidFile", "Initialize-Native",
                                  "Read-EnvFile $EnvFile")]
    assert at == sorted(at)
    hold = _function(code, "Test-StopHold")
    assert "Get-LogonStart" in hold and "$m.At -lt $logon" in hold      # older than this log-on: removed
    assert "not starting until the next log-on or the start command" in hold and "'announced {0}'" in hold
    assert "Win32_LogonSession" in _function(code, "Get-LogonStart")


def test_runbook_start_commands_remove_the_marker_first() -> None:
    text = RUNBOOK.read_text(encoding="utf-8")
    blocks = re.findall(r"```\n(.*?)```", text, re.S)
    starts = [ln for b in blocks for ln in b.splitlines()
              if "Start-ScheduledTask -TaskName 'XTNL engine'" in ln or "start-xtnl.ps1" in ln]
    assert len(starts) >= 3, starts                 # start (hidden), in a window, the etcd rebuild's step 6
    for ln in starts:
        assert REMOVE in ln and ln.index(REMOVE) < max(ln.find("Start-ScheduledTask"), ln.find("start-xtnl.ps1")), ln
    flat = re.sub(r"\s+", " ", text)
    for needle in ("Self-healing start (watchdog trigger)", "Stop marker", "every 5 min", "IgnoreNew",
                   "killed: session ended or console closed", "configuration still refused",
                   "configuration accepted again", "stopped by stop-xtnl.ps1 at T"):
        assert needle in flat, needle


def test_rules_record_the_watchdog_and_the_stop_marker() -> None:
    ops = (ROOT / ".claude" / "rules" / "operations.md").read_text(encoding="utf-8")
    line = next(ln for ln in ops.splitlines() if "**Self-healing start**" in ln)
    assert "(owner request 2026-12-31: self-recoverable, no flapping)" in line
    assert "every 5 min" in line and "start-xtnl.stopped" in line and "IgnoreNew" in line


def test_ups_watch_removes_the_marker_before_its_restart() -> None:
    code = "\n".join(_code_lines((LOCAL / "ups-watch.ps1").read_text(encoding="utf-8")))
    start = _function(code, "Start-EngineTask")
    assert start.index("Remove-StopMarker") < start.index("Start-ScheduledTask -TaskName $TaskName")
    battery = _function(code, "Step-OnBattery")
    assert battery.index("$script:S.MarkerBefore = Test-Path -LiteralPath $StopMarker") < battery.index(
        "$code = Invoke-StopXtnl")


# ---------------------------------------------------------------------------------------------- ALERT bookkeeping
@needs_powershell
def test_a_long_run_ended_by_a_kill_logs_no_alert(tmp_path: Path) -> None:
    code, log = _run_start(tmp_path, SIM_LOOP=f"125:{KILLED}:1,0.1:0:0")
    assert code == 0
    assert "ALERT" not in log, log
    assert f"attempt ended (exit {KILLED}), killed: session ended or console closed" in log


@needs_powershell
def test_down_time_after_a_long_run_counts_from_its_end(tmp_path: Path) -> None:
    code, log = _run_start(tmp_path, SIM_LOOP=f"125:{KILLED}:1," + ",".join(["8:10:0"] * 4) + ",0:0:0")
    assert code == 0
    alerts = [ln for ln in log.splitlines() if "ALERT: the engine has not run for" in ln]
    assert len(alerts) == 1 and "has not run for 32 min (last attempt exit 10: Docker engine not up)" in alerts[0]


@needs_powershell
def test_long_failed_attempts_without_an_engine_run_still_alert(tmp_path: Path) -> None:
    code, log = _run_start(tmp_path, SIM_LOOP="11:10:0,11:10:0,11:10:0,0:0:0")
    assert code == 0
    alerts = [ln for ln in log.splitlines() if "ALERT: the engine has not run for" in ln]
    assert len(alerts) == 1 and "has not run for 33 min" in alerts[0]


# ---------------------------------------------------------------------------------------------- configuration stop
@needs_powershell
def test_a_configuration_stop_alerts_at_most_hourly(tmp_path: Path) -> None:
    for _ in range(2):
        code, _log_text = _run_start(tmp_path, SIM_LOOP="0.1:78:1")
        assert code == 78
    log = _log(tmp_path)
    assert log.count("ALERT: configuration refused (exit 78") == 1
    assert "configuration still refused (the engine refused its configuration" in log
    refused = tmp_path / "var" / "logs" / "start-xtnl.refused"
    lines = refused.read_text(encoding="utf-8").splitlines()
    assert lines[1].startswith("the engine refused its configuration")
    # an hour later the same refusal ALERTs again
    old = (dt.datetime.now().astimezone() - dt.timedelta(minutes=61)).isoformat()
    refused.write_text(f"{old}\n{lines[1]}\n", encoding="utf-8")
    assert _run_start(tmp_path, SIM_LOOP="0.1:78:1")[0] == 78
    assert _log(tmp_path).count("ALERT: configuration refused (exit 78") == 2


@needs_powershell
def test_a_start_that_passes_the_checks_clears_the_refusal(tmp_path: Path) -> None:
    refused = _write_marker(tmp_path, "start-xtnl.refused",
                            dt.datetime.now().astimezone().isoformat() + "\nenv file missing\n")
    code, log = _run_start(tmp_path, SIM_LOOP="3:0:1")
    assert code == 0 and not refused.exists()
    assert log.count("configuration accepted again: the refusal of") == 1 and "(env file missing)" in log


# ---------------------------------------------------------------------------------------------- stop marker
@needs_powershell
def test_stop_marker_is_written_by_stop_xtnl_and_held_once_by_start_xtnl(tmp_path: Path) -> None:
    local = tmp_path / "deploy" / "local"
    local.mkdir(parents=True)
    shutil.copy(LOCAL / "stop-xtnl.ps1", local / "stop-xtnl.ps1")
    assert _ps(local / "stop-xtnl.ps1") == 0          # no pid file here: nothing to stop, the marker is written
    marker = tmp_path / "var" / "logs" / "start-xtnl.stopped"
    first = marker.read_text(encoding="utf-8").splitlines()[0]
    assert abs((dt.datetime.fromisoformat(first[:26] + first[-6:]) - dt.datetime.now().astimezone()).total_seconds()) < 120
    for _ in range(3):                                # the watchdog's relaunches
        code, log = _run_start(tmp_path)
        assert code == 0
    assert log.count("stopped by stop-xtnl.ps1 at") == 1, log
    assert "not starting until the next log-on or the start command" in log
    assert "start-xtnl starting" not in log and "start-xtnl exits" not in log and "ALERT" not in log
    assert marker.exists() and "announced " in marker.read_text(encoding="utf-8")
    assert not (tmp_path / "var" / "logs" / "start-xtnl.pid").exists()


@needs_powershell
def test_a_marker_from_before_this_log_on_is_removed_and_the_start_goes_on(tmp_path: Path) -> None:
    marker = _write_marker(tmp_path, "start-xtnl.stopped", "2000-01-01T00:00:00.0000000+00:00\n")
    code, log = _run_start(tmp_path)
    assert not marker.exists()
    assert "is older than this log-on" in log and "start-xtnl starting" in log
    # the start went on to the env file (none in the temporary folder): a configuration stop, ALERTed once
    assert code == 78 and "env file missing" in log and log.count("ALERT: configuration refused (exit 78") == 1
    assert _run_start(tmp_path)[0] == 78
    log = _log(tmp_path)
    # the unchanged refusal exits at once (step 1c), with its one line
    assert log.count("ALERT: configuration refused (exit 78") == 1
    assert log.count("configuration still refused (unchanged): env file missing") == 1
    assert log.count("start-xtnl starting") == 1


@needs_powershell
def test_an_unreadable_log_on_time_keeps_the_marker_valid(tmp_path: Path) -> None:
    marker = _write_marker(tmp_path, "start-xtnl.stopped", "2000-01-01T00:00:00.0000000+00:00\n")
    code, log = _run_start(tmp_path, SIM_NO_LOGON="1")
    assert code == 0 and marker.exists()
    assert "stopped by stop-xtnl.ps1 at" in log and "the log-on time could not be read" in log


@needs_powershell
def test_ups_mains_back_removes_only_the_marker_of_its_own_stop(tmp_path: Path) -> None:
    def run(pre_marker: bool) -> tuple[bool, str]:
        base = tmp_path / ("pre" if pre_marker else "none")
        local = base / "deploy" / "local"
        local.mkdir(parents=True)
        text = (LOCAL / "ups-watch.ps1").read_text(encoding="utf-8")
        (local / "ups-watch.ps1").write_text(text.replace(STATE_MARKER, UPS_STUBS + "\n" + STATE_MARKER),
                                             encoding="utf-8-sig")
        (local / "stop-xtnl.ps1").write_text(
            "param([switch]$Containers)\n"
            "$m = Join-Path (Resolve-Path (Join-Path $PSScriptRoot '..\\..')).Path 'var\\logs\\start-xtnl.stopped'\n"
            "[System.IO.File]::WriteAllText($m, (Get-Date).ToString('o'))\nWrite-Host 'stub stop'\n", encoding="utf-8")
        (base / "fake-shutdown.cmd").write_text("@exit /b 0\r\n", encoding="ascii")
        if pre_marker:
            _write_marker(base, "start-xtnl.stopped", "2026-01-01T00:00:00.0000000+00:00\n")
        else:
            (base / "var" / "logs").mkdir(parents=True)
        assert _ps(local / "ups-watch.ps1", "-PollSeconds", "5", "-Once", SIM_RUNTIME="5", SIM_MAINS_AFTER="1") == 0
        return (base / "var" / "logs" / "start-xtnl.stopped").exists(), _log(base)

    exists, log = run(pre_marker=False)
    assert not exists and "this stop's marker removed" in log
    exists, log = run(pre_marker=True)
    assert exists and "stopped on purpose before this stop" in log


# ---------------------------------------------------------------------------------------------- C1: orphan guard
def test_the_orphan_guard_runs_before_run_local_and_never_ends_a_process() -> None:
    code = "\n".join(_code_lines(_script("start-xtnl.ps1")))
    attempt = _function(code, "Invoke-Attempt")
    guard = "if (Test-EngineOrphan) { $script:ExitCode = 14; return }"
    assert attempt.count(guard) == 2
    assert attempt.index(guard) < attempt.index("$docker = Wait-Docker")           # before Docker: no noise
    last = attempt.rindex(guard)
    assert attempt.index("if (-not (Wait-Clock))") < last < attempt.index("running deploy\\local\\run-local.ps1")
    find = _function(code, "Find-EngineOrphan")
    assert "Get-CimInstance Win32_Process" in find and "$Root.TrimEnd('\\') + '\\'" in find
    assert "-m\\s+src\\.main" in find and "run-local\\.ps1" in find
    for forbidden in ("Stop-Process", "taskkill", "Stop-Tree", "Terminate", "Invoke-CimMethod"):
        assert forbidden not in find, forbidden
    once = _function(code, "Test-EngineOrphan")
    assert ("an engine from this folder is still running (pid {0}): not starting a second one; retrying" in once
            and "$script:OrphanNoted = $true" in once and "$script:OrphanNoted = $false" in once)
    loop = _function(code, "Invoke-RetryLoop")
    branch = loop[loop.index("if ($code -eq 14) {"):loop.index("$ranMinutes = 0.0")]
    assert "Start-Sleep -Seconds $RetryFirstS" in branch and "continue" in branch and "Write-Log" not in branch
    assert "14 { return 'an engine from this folder is still running' }" in _function(code, "Get-ExitMeaning")


@needs_powershell
def test_the_orphan_guard_logs_once_per_episode_and_never_starts_beside_it(tmp_path: Path) -> None:
    # attempts 1-2: an orphan (one line); 3: gone -> Docker (exit 10); 4-5: an orphan again (a new episode, one
    # line); 6: gone -> Docker, which ends the stubbed run
    code, log = _run_start(tmp_path, SIM_ORPHANS="4242,4242,,4243,4243,", SIM_DOCKER_END="2")
    assert code == 10, log
    lines = [ln for ln in log.splitlines() if "an engine from this folder is still running" in ln]
    assert len(lines) == 2, log
    assert "(pid 4242): not starting a second one; retrying" in lines[0] and "(pid 4243)" in lines[1]
    assert log.count("SIM docker wait") == 2 and "attempt ended (exit 14" not in log and "ALERT" not in log
    assert log.count("attempt ended (exit 10), Docker engine not up") == 1


@needs_powershell
def test_find_engine_orphan_sees_only_a_run_local_of_this_folder(tmp_path: Path) -> None:
    root = tmp_path / "srv"
    _install_start(root)
    sibling = tmp_path / "srv-other" / "deploy" / "local"       # a folder whose name starts with this root's
    sibling.mkdir(parents=True)
    for folder in (root / "deploy" / "local", sibling):
        (folder / "run-local.ps1").write_text("Start-Sleep -Seconds 60\r\n", encoding="utf-8")
    assert POWERSHELL is not None

    def found() -> str:
        script = root / "deploy" / "local" / "start-xtnl.ps1"
        assert _ps(script, SIM_FIND="1") == 0
        return str(re.findall(r"SIM found \[(\d*)\]", _log(root))[-1])

    other = subprocess.Popen([POWERSHELL, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
                              str(sibling / "run-local.ps1")])
    try:
        assert found() == ""                                     # srv-other is not srv
        mine = subprocess.Popen([POWERSHELL, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
                                 str(root / "deploy" / "local" / "run-local.ps1")])
        try:
            assert found() == str(mine.pid)
        finally:
            mine.kill()
            mine.wait(30)
    finally:
        other.kill()
        other.wait(30)


# ---------------------------------------------------------------------------------------------- C2: restart loop
def _run_local(tmp_path: Path, codes: str) -> tuple[int, str]:
    local = tmp_path / "deploy" / "local"
    local.mkdir(parents=True, exist_ok=True)
    text = (LOCAL / "run-local.ps1").read_text(encoding="utf-8")
    assert text.count(RUN_LOCAL_PY) == 1
    (local / "run-local.ps1").write_text(text.replace(RUN_LOCAL_PY, RUN_LOCAL_STUBS), encoding="utf-8-sig")
    env_file = tmp_path / "sim.env"
    env_file.write_text("XTNL_SINGLE_PC=1\n", encoding="utf-8")
    return _ps_out(local / "run-local.ps1", "-EnvFile", str(env_file), SIM_CODES=codes)


@needs_powershell
def test_the_restart_loop_alert_counts_hard_exits_and_crashes_together(tmp_path: Path) -> None:
    code, out = _run_local(tmp_path / "five", "70,1,1,71,1,0")
    assert code == 0, out
    alerts = [ln for ln in out.splitlines() if ln.startswith("ALERT: engine restart loop")]
    assert alerts == ["ALERT: engine restart loop: 5 restarts within 30 min (2 hard exits 70-79, 3 crashes; "
                      "last code 1); still restarting. See the engine lines above"], out
    assert out.count("engine hard exit (code 7") == 2 and out.count("engine crash (code 1)") == 3
    code, out = _run_local(tmp_path / "four", "70,1,1,71,0")
    assert code == 0 and "ALERT" not in out, out


def test_the_restart_loop_text_says_restarts() -> None:
    code = "\n".join(_code_lines(_script("run-local.ps1")))
    assert "$hardExits" not in code and "$restarts.Count -ge 5" in code
    assert "@{ At = $now; Kind = $kind }" in code and "$_.Kind -eq 'hard exit'" in code
    for path in (ROOT / ".claude" / "rules" / "operations.md", RUNBOOK):
        flat = re.sub(r"\s+", " ", path.read_text(encoding="utf-8"))
        assert "5 hard exits within 30 min" not in flat, path
        assert "5 restarts (hard exits or crashes) within 30 min" in flat, path


# ---------------------------------------------------------------------------------------------- C3: unchanged refusal
def test_the_unchanged_refusal_check_sits_after_the_stop_hold_and_stores_no_value() -> None:
    code = "\n".join(_code_lines(_script("start-xtnl.ps1")))
    main = _function(code, "Invoke-Main")
    at = [main.index(s) for s in ("if (Test-StopHold)", "$script:Fingerprint = Get-ConfigFingerprint",
                                  "if (Test-RefusedUnchanged $script:Fingerprint)", "start-xtnl starting",
                                  "Initialize-Native", "Read-EnvFile $EnvFile", "foreach ($n in $UserVarNames)")]
    assert at == sorted(at)
    fp = _function(code, "Get-ConfigFingerprint")
    assert "$set += $name" in fp and "LastWriteTimeUtc" in _function(code, "Get-FileStamp")
    assert "$v" not in fp                                         # only whether a variable is set, never its value
    assert "if ($script:ExitCode -eq 78 -and -not $script:RefusedQuiet) { Write-RefusedAlert }" in code


def _fingerprint(tmp_path: Path) -> str:
    lines = (tmp_path / "var" / "logs" / "start-xtnl.refused").read_text(encoding="utf-8").splitlines()
    return next(ln for ln in lines if ln.startswith("fingerprint "))


@needs_powershell
def test_an_unchanged_refusal_exits_quietly_and_a_change_runs_the_full_start(tmp_path: Path) -> None:
    code, log = _run_start(tmp_path)                       # no env file here: refused, ALERTed
    assert code == 78 and log.count("ALERT: configuration refused (exit 78") == 1
    fp = _fingerprint(tmp_path)
    assert re.fullmatch(r"fingerprint env=.*local\.env@missing; user=[A-Z0-9_,]*; head=unknown; "
                        r"files=missing,missing; venv=False", fp), fp
    for _ in range(2):                                     # two watchdog relaunches: quiet, one line
        assert _run_start(tmp_path)[0] == 78
    log = _log(tmp_path)
    assert log.count("configuration still refused (unchanged): env file missing") == 1
    assert log.count("start-xtnl starting") == 1 and log.count("start-xtnl exits") == 1
    assert log.count("ALERT:") == 1
    # a changed fingerprint (pyproject.toml written): the full start runs, the ALERT stays hourly
    (tmp_path / "pyproject.toml").write_text("[project]\n", encoding="utf-8")
    assert _run_start(tmp_path)[0] == 78
    log = _log(tmp_path)
    assert log.count("start-xtnl starting") == 2 and log.count("ALERT: configuration refused (exit 78") == 1
    assert "configuration still refused (env file missing); the ALERT of" in log
    assert _fingerprint(tmp_path) != fp and "noted " in (tmp_path / "var" / "logs" / "start-xtnl.refused").read_text(
        encoding="utf-8")
    assert _run_start(tmp_path)[0] == 78                   # the new fingerprint holds: quiet, no new line
    log = _log(tmp_path)
    assert log.count("start-xtnl starting") == 2 and log.count("configuration still refused (unchanged)") == 1
    # a marker older than 60 min: the full start runs and ALERTs again
    refused = tmp_path / "var" / "logs" / "start-xtnl.refused"
    lines = refused.read_text(encoding="utf-8").splitlines()
    old = (dt.datetime.now().astimezone() - dt.timedelta(minutes=61)).isoformat()
    refused.write_text("\n".join([old] + lines[1:]) + "\n", encoding="utf-8")
    assert _run_start(tmp_path)[0] == 78
    log = _log(tmp_path)
    assert log.count("start-xtnl starting") == 3 and log.count("ALERT: configuration refused (exit 78") == 2


# ---------------------------------------------------------------------------------------------- final review
def test_review_fixes_nested_worktrees_child_back_off_and_a_stop_that_cannot_write_its_marker() -> None:
    code = "\n".join(_code_lines(_script("start-xtnl.ps1")))
    find = _function(code, "Find-EngineOrphan")
    # a git worktree nested in this folder (Claude Code's .claude\worktrees\<name>) is another checkout's engine
    assert "$nested = $prefix + '.claude\\worktrees\\'" in find
    assert "if ($exe.StartsWith($nested, $cmp) -or $cl.IndexOf($nested, $cmp) -ge 0) { continue }" in find
    # a child step that keeps throwing backs off (doubling to its max), as the normal exit path does
    assert "$script:Api.Delay = [Math]::Min($script:Api.Delay * 2, $ApiRetryMaxS)" in code
    assert "$script:LiveView.Delay = [Math]::Min($script:LiveView.Delay * 2, $LiveViewRetryMaxS)" in code
    stop = "\n".join(_code_lines(_script("stop-xtnl.ps1")))
    write = stop.index("[System.IO.File]::WriteAllText($StopMarker")
    assert stop.rindex("try {", 0, write) < write < stop.index("stop marker not written") < stop.index("Get-StartXtnl\n")
