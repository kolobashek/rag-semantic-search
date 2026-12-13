param(
    [string]$Server = "",
    [string]$SourceExe = "",
    [string]$RootPath = (Join-Path $env:USERPROFILE "RAG Cloud Drive"),
    [switch]$Uninstall,
    [switch]$NoStart
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

if (-not $SourceExe -and -not $Uninstall) {
    $Project = Join-Path $PSScriptRoot "..\clients\windows-cloud-files\RagCloudFiles.csproj"
    $Version = ([xml](Get-Content -LiteralPath $Project -Raw)).Project.PropertyGroup.Version
    $SourceExe = Join-Path $PSScriptRoot "dist\cloud-files\$Version\RagCloudFiles.exe"
    $Expected = ((Get-Content -LiteralPath "$SourceExe.sha256" -Raw) -split '\s+')[0]
    if ($Expected -ne (Get-FileHash -LiteralPath $SourceExe -Algorithm SHA256).Hash) {
        throw "Cloud Files checksum mismatch"
    }
}

$InstallDir = Join-Path $env:LOCALAPPDATA "RAG Cloud Files"
$InstalledExe = Join-Path $InstallDir "RagCloudFiles.exe"
$RegistryPath = "HKCU:\Software\RAGCloudFiles"
$RunPath = "HKCU:\Software\Microsoft\Windows\CurrentVersion\Run"
$RecoveryTaskName = 'RAGCloudFiles-' + [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
$ShortcutPath = Join-Path ([Environment]::GetFolderPath('Programs')) 'RAG Cloud Files.lnk'

function Stop-InstalledProvider {
    $recoveryTask = Get-ScheduledTask -TaskName $RecoveryTaskName -ErrorAction SilentlyContinue
    if ($recoveryTask) {
        $recoveryTask | Disable-ScheduledTask | Out-Null
        $recoveryTask | Stop-ScheduledTask
    }
    Get-Process -Name "RagCloudFiles" -ErrorAction SilentlyContinue | ForEach-Object {
        try {
            if ([string]::Equals($_.Path, $InstalledExe, [StringComparison]::OrdinalIgnoreCase)) {
                Stop-Process -Id $_.Id -Force
                Wait-Process -Id $_.Id -Timeout 10 -ErrorAction SilentlyContinue
            }
        } catch {
            Write-Warning "Не удалось остановить provider PID $($_.Id): $_"
        }
    }
}

if ($Uninstall) {
    Stop-InstalledProvider
    if (Test-Path -LiteralPath $InstalledExe) {
        & $InstalledExe --root $RootPath --unregister
    }
    Remove-ItemProperty -Path $RunPath -Name "RAGCloudFiles" -ErrorAction SilentlyContinue
    if (Get-ScheduledTask -TaskName $RecoveryTaskName -ErrorAction SilentlyContinue) {
        Unregister-ScheduledTask -TaskName $RecoveryTaskName -Confirm:$false
    }
    Remove-Item -LiteralPath $ShortcutPath -Force -ErrorAction SilentlyContinue
    Remove-Item -LiteralPath $InstalledExe -Force -ErrorAction SilentlyContinue
    Write-Host "RAG Cloud Files удалён. Гидратированные локальные файлы сохранены в $RootPath."
    exit 0
}

if (-not $Server.Trim()) {
    throw "Для установки укажите -Server https://catalog.example.org"
}

if (-not (Test-Path -LiteralPath $SourceExe)) {
    throw "Provider не найден: $SourceExe"
}

Stop-InstalledProvider
New-Item -ItemType Directory -Path $InstallDir -Force | Out-Null
Copy-Item -LiteralPath $SourceExe -Destination $InstalledExe -Force
New-Item -Path $RegistryPath -Force | Out-Null
$existingRegistry = Get-ItemProperty -Path $RegistryPath -Name DeviceId -ErrorAction SilentlyContinue
$existingDeviceId = if ($existingRegistry) { [string]$existingRegistry.DeviceId } else { "" }
if (-not $existingDeviceId) {
    $existingDeviceId = "win-$env:COMPUTERNAME-$([guid]::NewGuid().ToString('N'))"
}
Set-ItemProperty -Path $RegistryPath -Name Server -Value $Server.TrimEnd('/')
Set-ItemProperty -Path $RegistryPath -Name RootPath -Value $RootPath
Set-ItemProperty -Path $RegistryPath -Name DeviceId -Value $existingDeviceId

$runCommand = '"' + $InstalledExe + '" --installed'
Set-ItemProperty -Path $RunPath -Name "RAGCloudFiles" -Value $runCommand

$shortcutShell = New-Object -ComObject WScript.Shell
$shortcut = $shortcutShell.CreateShortcut($ShortcutPath)
$shortcut.TargetPath = $InstalledExe
$shortcut.Arguments = '--installed'
$shortcut.WorkingDirectory = $InstallDir
$shortcut.IconLocation = $InstalledExe + ',0'
$shortcut.Save()
[Runtime.InteropServices.Marshal]::FinalReleaseComObject($shortcut) | Out-Null
[Runtime.InteropServices.Marshal]::FinalReleaseComObject($shortcutShell) | Out-Null

if (-not $NoStart) {
    Start-Process -FilePath $InstalledExe -WindowStyle Hidden
}
Write-Host "RAG Cloud Files установлен для $env:USERNAME. Корень: $RootPath"
