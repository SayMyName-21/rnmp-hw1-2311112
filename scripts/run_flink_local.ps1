param(
    [ValidateSet("earliest", "latest")]
    [string]$Offset = "earliest",
    [int]$WatermarkSec = 60,
    [int]$Parallelism = 4,
    [string]$Bootstrap = "localhost:9092",
    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]]$Extra = @()
)
$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$jobDir = Join-Path $root "flink-job"
. (Join-Path $PSScriptRoot "java_env.ps1")

Push-Location $jobDir
try {
    & .\mvnw.cmd -q -B compile dependency:build-classpath "-Dmdep.outputFile=target/classpath.txt" "-Dmdep.includeScope=compile"
    if ($LASTEXITCODE -ne 0) { throw "Maven build failed" }
} finally { Pop-Location }

$cp = (Join-Path $jobDir "target\classes") + ";" + (Get-Content (Join-Path $jobDir "target\classpath.txt") -Raw).Trim()
$opens = (Get-Content (Join-Path $jobDir ".mvn\jvm.config") -Raw).Trim() -split "\s+"
$jobArgs = @("--offset", $Offset, "--bootstrap", $Bootstrap, "--watermark-sec", "$WatermarkSec", "--parallelism", "$Parallelism", "--web-ui") + @($Extra | Where-Object { $_ })
& java @opens -cp $cp mk.finki.rnmp.SensorStreamJob @jobArgs
