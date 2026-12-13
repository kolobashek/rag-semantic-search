[CmdletBinding(SupportsShouldProcess)]
param([string]$Python = '')
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
if (-not $Python) { $Python = (Get-Command python.exe).Source }
$pythonw = Join-Path (Split-Path -Parent $Python) 'pythonw.exe'
if (-not (Test-Path -LiteralPath $pythonw -PathType Leaf)) { throw "Missing $pythonw" }
$name = 'RAG Cloud Evening Backup'
if (Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue) {
    throw 'Task already exists. Inspect it before changing the schedule.'
}
$user = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
$principal = New-ScheduledTaskPrincipal -UserId $user -LogonType Interactive -RunLevel Limited
$action = New-ScheduledTaskAction -Execute $pythonw -Argument '-E -m rag_catalog.cli.scheduled_backup' -WorkingDirectory $root
$triggers = foreach ($clock in '20:00', '20:30', '21:00', '21:30') {
    New-ScheduledTaskTrigger -Daily -At $clock
}
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -DontStopIfGoingOnBatteries
if ($PSCmdlet.ShouldProcess($name, 'Register daily backup with limited rights')) {
    Register-ScheduledTask -TaskName $name -Action $action -Principal $principal -Settings $settings -Trigger $triggers | Out-Null
    Get-ScheduledTaskInfo -TaskName $name | Select-Object TaskName, NextRunTime
}
