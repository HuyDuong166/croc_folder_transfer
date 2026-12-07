param(
    [Parameter(Mandatory = $true)]
    [ValidateSet('sender', 'receiver')]
    [string]$Role
)
# Dot-source: . .\lab\env.ps1 sender
# All changes apply only to this PowerShell process and its child processes.
$KIT = Split-Path -Parent $PSScriptRoot
$studyConfig = Join-Path $KIT ('work\config-' + $Role)
$studyRoleDir = Join-Path $KIT ('work\' + $Role)
New-Item -ItemType Directory -Path $studyConfig, $studyRoleDir -Force -ErrorAction Stop | Out-Null
$env:APPDATA = $studyConfig
$env:CROC_CONFIG_DIR = Join-Path $studyConfig 'croc'
$env:Path = (Join-Path $KIT 'bin') + [IO.Path]::PathSeparator + $env:Path
Remove-Item Env:CROC_SECRET -ErrorAction SilentlyContinue
Set-Location -LiteralPath $studyRoleDir -ErrorAction Stop
Write-Output ('Role: ' + $Role)
Write-Output ('Working directory: ' + (Get-Location).Path)
