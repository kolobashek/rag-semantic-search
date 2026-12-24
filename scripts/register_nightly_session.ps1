[CmdletBinding()]
param([string]$Python = '')
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
if (-not $Python) { $Python = (Get-Command python.exe).Source }
$pythonw = Join-Path (Split-Path -Parent $Python) 'pythonw.exe'
if (-not (Test-Path -LiteralPath $pythonw -PathType Leaf)) { throw "Missing $pythonw" }
$name = 'RAG Night Index Session Fallback'
$user = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
$principal = New-ScheduledTaskPrincipal -UserId $user -LogonType Interactive -RunLevel Limited
$argsText = '-c "import sys; sys.path.insert(0,''src''); from rag_catalog.cli.nightly_session import main; raise SystemExit(main())"'
$action = New-ScheduledTaskAction -Execute $pythonw -Argument $argsText -WorkingDirectory $root
$trigger = New-ScheduledTaskTrigger -Daily -At '00:02'
$repeat = New-ScheduledTaskTrigger -Once -At '00:02' -RepetitionInterval (New-TimeSpan -Minutes 5) -RepetitionDuration (New-TimeSpan -Minutes 357)
$trigger.Repetition = $repeat.Repetition
$slot = New-ScheduledTaskTrigger -Daily -At '03:00'
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
Register-ScheduledTask -TaskName $name -Action $action -Principal $principal -Settings $settings -Trigger @($trigger, $slot) -Force | Out-Null
