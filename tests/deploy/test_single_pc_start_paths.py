"""Every documented start after stop-xtnl.ps1 removes its stop marker first (F3 review: the start paths).

stop-xtnl.ps1 writes var\\logs\\start-xtnl.stopped and start-xtnl.ps1 holds a start while it is newer than the
log-on, so a plain `Start-ScheduledTask -TaskName 'XTNL engine'` after a stop leaves the engine stopped. Text checks
of the credential scripts and runbooks, the printed hints (absolute, single-quoted marker path), the runbook notes
on the watchdog, and status-xtnl.ps1's marker lines, run from an extracted copy with Windows PowerShell in a
temporary folder: never the task, Docker, a database or the engine.
"""
from __future__ import annotations

import datetime as dt
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

from tests.deploy.test_single_pc_autostart import _code_lines

ROOT = Path(__file__).resolve().parents[2]
LOCAL = ROOT / "deploy" / "local"
RUNBOOKS = ROOT / "docs" / "runbooks"
POWERSHELL = shutil.which("powershell.exe") or shutil.which("powershell")
needs_powershell = pytest.mark.skipif(POWERSHELL is None or os.name != "nt", reason="Windows PowerShell not available")

START = re.compile(r"Start-ScheduledTask (?:-TaskName )?'XTNL engine'")
GUARD = re.compile(r"Remove-Item -LiteralPath (?:var\\logs\\start-xtnl\.stopped|'\{0\}') "
                   r"-ErrorAction SilentlyContinue; $")
CRED_SCRIPTS = ("new-api-credentials.ps1", "new-liveview-credentials.ps1", "new-md-credentials.ps1")
DOCS = (RUNBOOKS / "live-view.md", RUNBOOKS / "order-server-api.md", RUNBOOKS / "deadman-receiver-home.md",
        RUNBOOKS / "home-backup-restore.md", ROOT / "docs" / "design" / "home-server-plan.md")
ABS_HINT = ("Write-Host (\"  Remove-Item -LiteralPath '{0}' -ErrorAction SilentlyContinue; Start-ScheduledTask "
            "-TaskName 'XTNL engine'\" -f ((Join-Path $Root 'var\\logs\\start-xtnl.stopped') -replace \"'\", \"''\"))")
MARKER_HINT = ("\"  Remove-Item -LiteralPath '{0}' -ErrorAction SilentlyContinue; Start-ScheduledTask -TaskName '{1}'\" "
               "-f ($StopMarker -replace \"'\", \"''\"), $TaskName)")


def _flat(path: Path) -> str:
    return re.sub(r"\s+", " ", path.read_text(encoding="utf-8"))


def _ps_file(script: Path, *args: str) -> subprocess.CompletedProcess[str]:
    assert POWERSHELL is not None
    return subprocess.run([POWERSHELL, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(script), *args],
                          capture_output=True, text=True, timeout=120, check=False)


# ---------------------------------------------------------------------------------------------- no plain start
@pytest.mark.parametrize("path", [LOCAL / n for n in CRED_SCRIPTS] + list(DOCS), ids=lambda p: p.name)
def test_every_engine_start_removes_the_stop_marker_first(path: Path) -> None:
    flat = _flat(path)
    starts = list(START.finditer(flat))
    assert starts, path.name
    for m in starts:
        before = flat[max(0, m.start() - 120):m.start()]
        assert GUARD.search(before), f"{path.name}: plain start: ...{flat[m.start() - 80:m.end()]}"


@pytest.mark.parametrize("name", CRED_SCRIPTS)
def test_credential_scripts_print_the_absolute_marker_path(name: str) -> None:
    lines = _code_lines((LOCAL / name).read_text(encoding="utf-8"))
    hints = [ln.strip() for ln in lines if "Write-Host" in ln and "Start-ScheduledTask" in ln]
    assert hints == [ABS_HINT], hints
    assert "$Root = (Resolve-Path (Join-Path $PSScriptRoot '..\\..')).Path" in "\n".join(lines)
    code = "\n".join(lines)
    assert code.index("stop-xtnl.ps1'") < code.index(ABS_HINT)          # the stop line, then the start line


@pytest.mark.parametrize("name", ("stop-xtnl.ps1", "install-autostart.ps1", "ups-watch.ps1"))
def test_marker_hints_are_absolute_and_single_quoted(name: str) -> None:
    code = "\n".join(_code_lines((LOCAL / name).read_text(encoding="utf-8")))
    assert "-LiteralPath var\\logs" not in code                          # no relative marker path left
    if name == "ups-watch.ps1":
        alert = next(ln for ln in code.splitlines() if "ALERT: could not start" in ln)
        assert "Remove-Item -LiteralPath '{2}' -ErrorAction SilentlyContinue; Start-ScheduledTask -TaskName '{0}'" in alert
        assert alert.rstrip().endswith("-f $TaskName, $_.Exception.GetType().Name, ($StopMarker -replace \"'\", \"''\"))")
    else:
        assert f"Write-Host ({MARKER_HINT}" in code


@needs_powershell
def test_stop_xtnl_prints_the_start_command_with_the_absolute_marker(tmp_path: Path) -> None:
    base = tmp_path / "o'brien"                                         # a quote in the path is doubled
    local = base / "deploy" / "local"
    local.mkdir(parents=True)
    shutil.copy(LOCAL / "stop-xtnl.ps1", local / "stop-xtnl.ps1")
    out = _ps_file(local / "stop-xtnl.ps1")                             # no pid file: nothing to stop
    assert out.returncode == 0, out.stderr
    marker = str(base / "var" / "logs" / "start-xtnl.stopped").replace("'", "''")
    want = f"  Remove-Item -LiteralPath '{marker}' -ErrorAction SilentlyContinue; Start-ScheduledTask -TaskName 'XTNL engine'"
    assert want in out.stdout.splitlines(), out.stdout


# ---------------------------------------------------------------------------------------------- runbook notes
def test_runbook_notes_the_watchdog_after_a_start_and_the_conhost_install() -> None:
    text = (RUNBOOKS / "single-pc-autostart.md").read_text(encoding="utf-8")
    section = re.sub(r"\s+", " ", text[text.index("## Start, stop, status"):])
    section = section[:section.index(" ## ")]
    for needle in ("If `status-xtnl.ps1` shows the task not running a few seconds after the start command",
                   "it starts within 5 min: the watchdog trigger", "stop marker: held since T",
                   "configuration refused: <reason>", "never values"):
        assert needle in section, needle
    watchdog = re.sub(r"\s+", " ", text[text.index("**Self-healing start (watchdog trigger).**"):
                                         text.index("**Stop marker.**")])
    for needle in ("A held start (stop marker) or a refused one", "Windows Terminal as the default terminal",
                   "each 5-min relaunch opens a short-lived console window", "install with `-ViaConhost`"):
        assert needle in watchdog, needle


# ---------------------------------------------------------------------------------------------- status-xtnl.ps1
def _status_code() -> str:
    return "\n".join(_code_lines((LOCAL / "status-xtnl.ps1").read_text(encoding="utf-8")))


def test_status_shows_the_stop_marker_and_the_refusal() -> None:
    code = _status_code()
    for needle in ("$StopMarker = Join-Path $LogDir 'start-xtnl.stopped'",
                   "$RefusedMarker = Join-Path $LogDir 'start-xtnl.refused'",
                   "\"stop marker: held since {0} (start with: {1})\" -f $stop.At, $StartCommand",
                   "\"configuration refused: {0} (last ALERT {1};"):
        assert needle in code, needle
    assert "Remove-Item -LiteralPath '{0}' -ErrorAction SilentlyContinue; Start-ScheduledTask -TaskName '{1}'" in code
    # both read, never written or removed: status-xtnl.ps1 stays read-only
    for forbidden in ("Remove-Item -LiteralPath $StopMarker", "Remove-Item -LiteralPath $RefusedMarker",
                      "WriteAllText", "Set-Content", "Out-File"):
        assert forbidden not in code, forbidden


def _status_block(log_dir: Path) -> str:
    """The marker part of status-xtnl.ps1 (its variables, Read-Marker and the two lines), nothing else."""
    text = (LOCAL / "status-xtnl.ps1").read_text(encoding="utf-8").replace("\r\n", "\n")
    head = text[text.index("$StopMarker = Join-Path $LogDir"):text.index("$Py = Join-Path $Root")]
    fn = text[text.index("function Read-Marker"):text.index("function Format-LogLine")]
    body = text[text.index("$stop = Read-Marker $StopMarker"):text.index("Show-Title 'containers")]
    log = str(log_dir).replace("'", "''")
    return f"$LogDir = '{log}'\n$TaskName = 'XTNL engine'\n{head}{fn}{body}"


def _run_status(tmp_path: Path) -> str:
    script = tmp_path / "status-block.ps1"
    script.write_text(_status_block(tmp_path / "var" / "logs"), encoding="utf-8-sig")
    out = _ps_file(script)
    assert out.returncode == 0, out.stderr
    return out.stdout


@needs_powershell
def test_status_lines_from_the_markers(tmp_path: Path) -> None:
    base = tmp_path / "o'brien"
    logs = base / "var" / "logs"
    logs.mkdir(parents=True)
    assert _run_status(base).strip() == ""                               # no marker: no line
    stopped = "2026-12-31T10:00:00.0000000+00:00"
    (logs / "start-xtnl.stopped").write_bytes(f"{stopped}\r\nannounced {stopped}\r\n".encode())
    (logs / "start-xtnl.refused").write_bytes(
        f"{stopped}\r\nnot set in the Windows User environment: STONE_X_PASS, X=hunter2\r\n".encode())
    out = _run_status(base).splitlines()
    at = dt.datetime.fromisoformat("2026-12-31T10:00:00+00:00").astimezone().strftime("%Y-%m-%d %H:%M:%S")
    marker = str(logs / "start-xtnl.stopped").replace("'", "''")
    assert out[0] == (f"stop marker: held since {at} (start with: Remove-Item -LiteralPath '{marker}' "
                      "-ErrorAction SilentlyContinue; Start-ScheduledTask -TaskName 'XTNL engine')")
    assert out[1].startswith("configuration refused: not set in the Windows User environment: STONE_X_PASS, X=*** "
                             f"(last ALERT {at};"), out[1]
    assert "hunter2" not in "\n".join(out)
    # an unreadable first line: the file time; an empty refusal: the generic reason
    (logs / "start-xtnl.stopped").write_bytes(b"garbage\r\n")
    (logs / "start-xtnl.refused").write_bytes(b"garbage\r\n")
    out = _run_status(base).splitlines()
    assert out[0].startswith("stop marker: held since 20") and "(start with: Remove-Item" in out[0]
    assert out[1].startswith("configuration refused: configuration refused (last ALERT 20"), out[1]
