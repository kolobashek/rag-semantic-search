param([string]$OutputPath)
$ErrorActionPreference = 'Stop'
$frameworkDir = Join-Path $env:WINDIR 'Microsoft.NET/Framework64/v4.0.30319'
if (-not (Test-Path -LiteralPath (Join-Path $frameworkDir 'csc.exe'))) {
    $frameworkDir = Join-Path $env:WINDIR 'Microsoft.NET/Framework/v4.0.30319'
}
$compiler = Join-Path $frameworkDir 'csc.exe'
$output = if ($OutputPath) { [IO.Path]::GetFullPath($OutputPath) } else { Join-Path $PSScriptRoot 'LocalSwitcher.exe' }
$icon = Join-Path $PSScriptRoot 'switcher.ico'
$sources = @(Get-ChildItem -LiteralPath $PSScriptRoot -Filter '*.cs' -File | ForEach-Object FullName)
$references = @('System.Windows.Forms.dll', 'System.Drawing.dll', 'System.Xml.Linq.dll', 'System.IO.Compression.dll',
    (Join-Path $frameworkDir 'WPF/UIAutomationClient.dll'),
    (Join-Path $frameworkDir 'WPF/UIAutomationTypes.dll'),
    (Join-Path $frameworkDir 'WPF/WindowsBase.dll')) | ForEach-Object { "/reference:$_" }
& $compiler /nologo /target:winexe /platform:anycpu /optimize+ /codepage:65001 /warn:4 "/out:$output" "/win32icon:$icon" @references @sources
if ($LASTEXITCODE -ne 0) { throw "Compiler exit code $LASTEXITCODE" }
$test = Start-Process -FilePath $output -ArgumentList '--self-test' -Wait -PassThru -WindowStyle Hidden
if ($test.ExitCode -ne 0) { throw "Self-test exit code $($test.ExitCode)" }
Write-Output $output
