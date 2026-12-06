$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$venv = Join-Path $root ".venv"
if (-not (Test-Path $venv)) { python -m venv $venv }
& (Join-Path $venv "Scripts\python.exe") -m pip install -q --upgrade pip
& (Join-Path $venv "Scripts\python.exe") -m pip install -q -r (Join-Path $root "requirements.txt")
Write-Host "Python env ready: $venv"
