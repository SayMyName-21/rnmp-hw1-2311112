$ErrorActionPreference = "Stop"
& (Join-Path $PSScriptRoot "stop_flink_jobs.ps1")
& (Join-Path $PSScriptRoot "create_topics.ps1") -Reset
$runs = Join-Path (Split-Path -Parent $PSScriptRoot) "runs"
if (Test-Path $runs) { Remove-Item -Recurse -Force $runs }
Write-Host "Topics recreated, jobs cancelled, runs/ cleared"
