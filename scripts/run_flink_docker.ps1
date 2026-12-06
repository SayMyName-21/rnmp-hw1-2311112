param(
    [ValidateSet("earliest", "latest")]
    [string]$Offset = "earliest",
    [int]$WatermarkSec = 60,
    [int]$Parallelism = 4,
    [switch]$NoBuild,
    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]]$Extra = @()
)
$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
. (Join-Path $PSScriptRoot "java_env.ps1")

if (-not $NoBuild) {
    Push-Location (Join-Path $root "flink-job")
    try {
        & .\mvnw.cmd -q -B -DskipTests package
        if ($LASTEXITCODE -ne 0) { throw "Maven build failed" }
    } finally { Pop-Location }
}

docker compose -f (Join-Path $root "flink-cluster\docker-compose.yml") up -d --wait
if ($LASTEXITCODE -ne 0) { throw "Flink cluster failed to start" }

$jobArgs = @("--offset", $Offset, "--bootstrap", "kafka:9093", "--watermark-sec", "$WatermarkSec", "--parallelism", "$Parallelism") + $Extra
docker exec flink-jobmanager ./bin/flink run -d /opt/jobs/sensor-stream-job-1.0.0.jar @jobArgs
if ($LASTEXITCODE -ne 0) { throw "Job submission failed" }
Write-Host "Flink UI: http://localhost:8081"
Write-Host "Logs (late records etc.): docker logs -f flink-taskmanager"
