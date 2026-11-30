$ErrorActionPreference = "Stop"
if (-not $env:JAVA_HOME -or -not (Test-Path (Join-Path $env:JAVA_HOME "bin\java.exe"))) {
    throw "Set JAVA_HOME to a JDK 21 installation first, e.g. `$env:JAVA_HOME = 'C:\path\to\jdk-21'"
}

$root = Split-Path -Parent $PSScriptRoot
Push-Location $root
try {
    Remove-Item "target\benchmark-results.txt" -ErrorAction SilentlyContinue
    .\mvnw.cmd -B test "-Dgroups=benchmark" "-DexcludedGroups=" "-Dtest=FairhookBenchmarkTest"
} finally {
    Pop-Location
}
