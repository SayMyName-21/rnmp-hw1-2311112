param(
    [string]$Month = "2026-09",
    [string]$Sensor = "pms5003"
)
$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$dataDir = Join-Path $root "data"
New-Item -ItemType Directory -Force -Path $dataDir | Out-Null
$name = "${Month}_${Sensor}"
$zip = Join-Path $dataDir "$name.zip"
$csv = Join-Path $dataDir "$name.csv"
$url = "https://archive.sensor.community/csv_per_month/$Month/$name.zip"

if (Test-Path $csv) {
    Write-Host "Already present: $csv"
    exit 0
}
if (-not (Test-Path $zip)) {
    Write-Host "Downloading $url"
    $ProgressPreference = "SilentlyContinue"
    Invoke-WebRequest -Uri $url -OutFile $zip -UseBasicParsing
}
Write-Host "Extracting $zip"
Expand-Archive -Path $zip -DestinationPath $dataDir -Force
if (-not (Test-Path $csv)) {
    $found = Get-ChildItem $dataDir -Filter "*.csv" | Select-Object -First 1
    if ($null -eq $found) { throw "No CSV found in $zip" }
    Move-Item $found.FullName $csv
}
Write-Host "Ready: $csv"
