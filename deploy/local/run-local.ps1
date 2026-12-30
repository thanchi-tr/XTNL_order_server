<#
.SYNOPSIS
  Run the XTNL engine on this machine against the throwaway containers (Stage 0, development only).

.DESCRIPTION
  Loads deploy/env/local.env (or local.env.example when local.env is missing) into this process's
  environment, optionally applies the migrations, then starts `python -m src.main`. Ctrl+C drains and exits.
  Phase 1 never sends orders. Start the containers first:
      docker compose -f deploy/docker-compose.dev.yml up -d --wait

  Single-PC mode (.claude/rules/operations.md s17, docs/runbooks/downtime-catchup.md): the engine is restarted
  after every exit but a clean stop (exit 0): a hard exit (exit codes 70-79: fence, LEADER_INIT / DRAINING
  deadline, critical task, watchdog), which is what happens when the PC slept longer than the lease, and any crash
  (an unhandled exception, a kill from Task Manager, out of memory; chaos round 1, 2026-12-31: a crash used to end
  this script and wait for start-xtnl.ps1's 60 s retry). Each restart records a new engine_runs row and runs a
  start-up catch-up from the last recorded coverage. A clean stop (Ctrl+C) or a configuration error found by
  --check-config ends the script. -NoRestart runs the engine once. 5 or more restarts (hard exits or crashes,
  counted together) within 30 min log an 'ALERT: engine restart loop' line naming how many of each (again every
  30 min while it lasts).

  XTNL_SINGLE_PC=1 is set for the engine unless the env file (or the calling environment) sets it: on this PC a
  SAFE_HOLD is resumed by the engine itself after a cool-down (operations.md s4 / s17, src/runtime/single_pc.py).
  The AWS nodes never run this script and never set it.

.EXAMPLE
  powershell -ExecutionPolicy Bypass -File deploy/local/run-local.ps1 -Migrate
#>
param(
    [switch]$Migrate,
    [switch]$CheckOnly,
    [string]$EnvFile,
    [switch]$NoRestart
)
$ErrorActionPreference = 'Stop'
$root = Resolve-Path (Join-Path $PSScriptRoot '..\..')
Set-Location $root
if (-not $EnvFile) {
    $EnvFile = Join-Path $root 'deploy\env\local.env'
    if (-not (Test-Path $EnvFile)) { $EnvFile = Join-Path $root 'deploy\env\local.env.example' }
}
Write-Host "env file: $EnvFile"
foreach ($line in Get-Content $EnvFile) {
    $t = $line.Trim()
    if ($t -eq '' -or $t.StartsWith('#')) { continue }
    $i = $t.IndexOf('=')
    if ($i -lt 1) { continue }
    [Environment]::SetEnvironmentVariable($t.Substring(0, $i).Trim(), $t.Substring($i + 1).Trim(), 'Process')
}
if (([string][Environment]::GetEnvironmentVariable('XTNL_SINGLE_PC', 'Process')).Trim() -eq '') {
    [Environment]::SetEnvironmentVariable('XTNL_SINGLE_PC', '1', 'Process')
}
Write-Host ("XTNL_SINGLE_PC={0}" -f $env:XTNL_SINGLE_PC)
$py = Join-Path $root '.venv\Scripts\python.exe'
if ($Migrate) { & $py -m src.db.migrate; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE } }
& $py -m src.main --check-config
if ($LASTEXITCODE -ne 0 -or $CheckOnly) { exit $LASTEXITCODE }
$delay = 5
$restarts = @()           # the restarts (any exit but 0) within the last 30 min: @{ At; Kind }
$nextAlert = Get-Date
while ($true) {
    $started = Get-Date
    & $py -m src.main
    $code = $LASTEXITCODE
    # 0 = a clean stop (Ctrl+C / SIGINT drained). Everything else is restarted: 70-79 = src/runtime/exits.py
    # EXIT_CODES (hard exits) and any crash (1, a kill, out of memory). The configuration was checked above.
    if ($NoRestart -or $code -eq 0) { exit $code }
    if (((Get-Date) - $started).TotalSeconds -ge 600) { $delay = 5 }
    $kind = if ($code -ge 70 -and $code -le 79) { 'hard exit' } else { 'crash' }
    $now = Get-Date
    $cutoff = $now.AddMinutes(-30)
    $restarts = @(@($restarts | Where-Object { $_.At -ge $cutoff }) + @(@{ At = $now; Kind = $kind }))
    # 5 restarts within 30 min, hard exits and crashes together
    if ($restarts.Count -ge 5 -and $now -ge $nextAlert) {
        $hard = @($restarts | Where-Object { $_.Kind -eq 'hard exit' }).Count
        Write-Host ("ALERT: engine restart loop: {0} restarts within 30 min ({1} hard exits 70-79, {2} crashes; last code {3}); still restarting. See the engine lines above" -f $restarts.Count, $hard, ($restarts.Count - $hard), $code)
        $nextAlert = $now.AddMinutes(30)
    }
    Write-Host "engine $kind (code $code); restarting in $delay s (its start-up catch-up re-reads what changed meanwhile). Ctrl+C stops."
    Start-Sleep -Seconds $delay
    $delay = [Math]::Min($delay * 2, 120)
}
