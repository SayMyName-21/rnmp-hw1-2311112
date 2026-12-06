param([switch]$Down)
$ErrorActionPreference = "Continue"
$running = docker exec flink-jobmanager ./bin/flink list -r 2>$null | Select-String -Pattern "([0-9a-f]{32})" -AllMatches
foreach ($m in $running) {
    $id = $m.Matches[0].Groups[1].Value
    Write-Host "Cancelling $id"
    docker exec flink-jobmanager ./bin/flink cancel $id | Out-Null
}
if ($Down) {
    docker compose -f (Join-Path (Split-Path -Parent $PSScriptRoot) "flink-cluster\docker-compose.yml") down
}
