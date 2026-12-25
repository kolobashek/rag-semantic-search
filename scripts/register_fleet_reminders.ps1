[CmdletBinding()]
param(
    [Parameter(Mandatory=$true)][ValidatePattern('^[a-zA-Z0-9._-]{1,64}$')][string]$Username,
    [string]$Python = ''
)
$ErrorActionPreference = 'Stop'
$project = Split-Path -Parent $PSScriptRoot
$taskName = "RAG Fleet Reminders - $Username"
if (-not $Python) { $Python = (Get-Command python.exe -ErrorAction Stop).Source }
$pythonw = Join-Path (Split-Path -Parent $Python) 'pythonw.exe'
if (-not (Test-Path -LiteralPath $pythonw -PathType Leaf)) { throw "Missing $pythonw" }
$existing = Get-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue
if ($existing) { throw "Task already exists: $taskName" }
$argsText = '-B -X utf8 -c "import sys; sys.path.insert(0, ''src''); from rag_catalog.cli.fleet_reminders import main; raise SystemExit(main())" --send --username=' + $Username
$user = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
$action = New-ScheduledTaskAction -Execute $pythonw -Argument $argsText -WorkingDirectory $project
$principal = New-ScheduledTaskPrincipal -UserId $user -LogonType Interactive -RunLevel Limited
$triggers = foreach ($hour in 9, 12, 16) {
    New-ScheduledTaskTrigger -Daily -At (Get-Date -Hour $hour -Minute 0 -Second 0)
}
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -StartWhenAvailable -ExecutionTimeLimit (New-TimeSpan -Minutes 10) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
Register-ScheduledTask -TaskName $taskName -Action $action -Principal $principal -Settings $settings -Trigger $triggers | Select-Object TaskName, State
