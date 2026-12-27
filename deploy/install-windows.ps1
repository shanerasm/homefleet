# install runner as a scheduled task (Windows) — run as Administrator
$Dir = "$env:USERPROFILE\homefleet-node"
New-Item -ItemType Directory -Force -Path $Dir | Out-Null
# 2026-12-27 (Neo): two fixes from the windows-pc install —
# 1) do NOT clobber an existing per-node .env (repo runner/ carries a mac-studio .env;
#    Copy-Item -Force would install FLEET_NAME=mac-studio on every Windows node)
# 2) ExecutionTimeLimit Zero — default 72h would kill the long-running daemon
if (-not (Test-Path "$Dir\runner\.env")) {
    Copy-Item -Recurse -Force "$PSScriptRoot\..\runner" "$Dir\"
    if (-not (Test-Path "$Dir\runner\.env")) { Write-Error "put runner\.env in place first (FLEET_NAME must be THIS machine)"; exit 1 }
} else {
    Copy-Item -Force "$PSScriptRoot\..\runner\agent_runner.py" "$Dir\runner\agent_runner.py"
}
$Action = New-ScheduledTaskAction -Execute "python" -Argument "$Dir\runner\agent_runner.py" -WorkingDirectory "$Dir\runner"
$Trigger = New-ScheduledTaskTrigger -AtStartup
$Settings = New-ScheduledTaskSettingsSet -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1) -ExecutionTimeLimit ([TimeSpan]::Zero)
# RunLevel: standard user — runner needs no admin, and standard level keeps it
# stoppable/manageable from non-elevated shells. windows-pc installed 2026-12-27.
Register-ScheduledTask -TaskName "HomefleetRunner" -Action $Action -Trigger $Trigger -Settings $Settings -User $env:USERNAME -Force
Start-ScheduledTask -TaskName "HomefleetRunner"
Write-Host "installed+started. check: Get-ScheduledTask HomefleetRunner"
