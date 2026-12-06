param(
    [string]$Start = "2026-09-01T00:00:00",
    [string]$End = "2026-09-01T06:00:00",
    [double]$Speedup = 720,
    [double]$LateProb = 0.05,
    [double]$MaxDelaySec = 120,
    [int]$WatermarkSec = 60,
    [int]$SettleSec = 15,
    [switch]$NoFlush,
    [string]$OutDir = ""
)
$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$python = Join-Path $root ".venv\Scripts\python.exe"
$env:PYTHONIOENCODING = "utf-8"

function Get-TopicCount([string]$topic) {
    $lines = docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $topic
    $sum = 0
    foreach ($l in $lines) { $sum += [long]($l.Split(":")[-1]) }
    return $sum
}

function Wait-JobRunning([string]$runId) {
    for ($i = 0; $i -lt 90; $i++) {
        $jobs = (Invoke-RestMethod http://localhost:8081/jobs/overview).jobs |
            Where-Object { $_.state -eq "RUNNING" -and $_.name -like "*($runId,*" }
        foreach ($j in $jobs) {
            if ($j.tasks.running -eq $j.tasks.total) { return $j.jid }
        }
        Start-Sleep -Seconds 2
    }
    throw "Job $runId did not reach RUNNING"
}

function Wait-OutputSettled {
    $prev = -1
    $stable = 0
    while ($stable -lt $SettleSec) {
        $n = (Get-TopicCount "sensor-analytics") + (Get-TopicCount "sensor-alerts")
        if ($n -eq $prev -and $n -gt 0) { $stable += 3 } else { $stable = 0 }
        $prev = $n
        Start-Sleep -Seconds 3
    }
}

& (Join-Path $PSScriptRoot "stop_flink_jobs.ps1")
& (Join-Path $PSScriptRoot "create_topics.ps1") -Reset

Write-Host "=== Run 1: latest (live, paced at ${Speedup}x) ==="
& (Join-Path $PSScriptRoot "run_flink_docker.ps1") -Offset latest -WatermarkSec $WatermarkSec
$latestJob = Wait-JobRunning "latest"
$t0 = Get-Date
$producerArgs = @("--speedup", "$Speedup", "--start", $Start, "--end", $End,
    "--late-prob", "$LateProb", "--max-delay-sec", "$MaxDelaySec", "--log-every", "20000")
if (-not $NoFlush) { $producerArgs += "--flush" }
& $python -I (Join-Path $root "producer\producer.py") @producerArgs
if ($LASTEXITCODE -ne 0) { throw "Producer failed" }
Wait-OutputSettled
Write-Host ("latest run wall time incl. production: {0:N1}s" -f ((Get-Date) - $t0).TotalSeconds)
docker exec flink-jobmanager ./bin/flink cancel $latestJob | Out-Null

Write-Host "=== Run 2: earliest (replay of the same topic) ==="
$t1 = Get-Date
& (Join-Path $PSScriptRoot "run_flink_docker.ps1") -Offset earliest -WatermarkSec $WatermarkSec -NoBuild
$earliestJob = Wait-JobRunning "earliest"
Wait-OutputSettled
Write-Host ("earliest run wall time incl. submit: {0:N1}s" -f ((Get-Date) - $t1).TotalSeconds)
docker exec flink-jobmanager ./bin/flink cancel $earliestJob | Out-Null

Write-Host "Late records logged by the Flink job:"
$since = "{0}s" -f ([int]((Get-Date) - $t0).TotalSeconds + 30)
$ErrorActionPreference = "Continue"
docker logs flink-taskmanager --since $since 2>&1 | ForEach-Object { "$_" } | Where-Object { $_ -like "*LATE record*" }
$ErrorActionPreference = "Stop"

if (-not $OutDir) { $OutDir = if ($NoFlush) { Join-Path $root "runs\noflush" } else { Join-Path $root "runs" } }
& $python -I (Join-Path $PSScriptRoot "compare_runs.py") --out $OutDir
