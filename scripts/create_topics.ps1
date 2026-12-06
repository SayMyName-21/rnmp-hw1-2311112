param(
    [switch]$Reset,
    [string]$Container = "kafka",
    [int]$RawPartitions = 4,
    [int]$OutPartitions = 4
)
$ErrorActionPreference = "Stop"
$kt = "/opt/kafka/bin/kafka-topics.sh"
$bs = "localhost:9092"
$topics = @(
    @{ Name = "sensor-raw"; Partitions = $RawPartitions },
    @{ Name = "sensor-analytics"; Partitions = $OutPartitions },
    @{ Name = "sensor-alerts"; Partitions = $OutPartitions }
)

if ($Reset) {
    foreach ($t in $topics) {
        Write-Host "Deleting $($t.Name)"
        docker exec $Container $kt --bootstrap-server $bs --delete --if-exists --topic $t.Name
    }
    Start-Sleep -Seconds 3
}

foreach ($t in $topics) {
    docker exec $Container $kt --bootstrap-server $bs --create --if-not-exists --topic $t.Name --partitions $t.Partitions --replication-factor 1 --config retention.ms=-1
    if ($LASTEXITCODE -ne 0) { throw "Failed to create $($t.Name)" }
}
docker exec $Container $kt --bootstrap-server $bs --describe --topic "sensor-raw,sensor-analytics,sensor-alerts" | Select-String "PartitionCount"
