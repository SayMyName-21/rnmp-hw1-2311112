function Get-JdkMajor([string]$jdkHome) {
    $release = Join-Path $jdkHome "release"
    if (-not (Test-Path (Join-Path $jdkHome "bin\javac.exe")) -or -not (Test-Path $release)) { return 0 }
    $line = Get-Content $release | Where-Object { $_ -like "JAVA_VERSION=*" } | Select-Object -First 1
    if ($line -match '"(\d+)(\.(\d+))?') {
        $major = [int]$Matches[1]
        if ($major -eq 1) { $major = [int]$Matches[3] }
        return $major
    }
    return 0
}

if (-not $env:JAVA_HOME -or (Get-JdkMajor $env:JAVA_HOME) -lt 17) {
    $candidates = @()
    foreach ($dir in @("$env:USERPROFILE\.jdks", "C:\Program Files\Java", "C:\Program Files\Eclipse Adoptium", "C:\Program Files\Microsoft", "C:\Program Files\Zulu")) {
        if (Test-Path $dir) { $candidates += Get-ChildItem $dir -Directory }
    }
    $jdk = $candidates |
        ForEach-Object { [pscustomobject]@{ Path = $_.FullName; Major = (Get-JdkMajor $_.FullName) } } |
        Where-Object { $_.Major -ge 17 } |
        Sort-Object @{ Expression = { [math]::Abs($_.Major - 17) } }, Major |
        Select-Object -First 1
    if ($null -eq $jdk) { throw "No JDK 17+ found. Install JDK 17 or set JAVA_HOME." }
    $env:JAVA_HOME = $jdk.Path
}
$env:Path = "$env:JAVA_HOME\bin;$env:Path"
Write-Host "Using JAVA_HOME=$env:JAVA_HOME"
