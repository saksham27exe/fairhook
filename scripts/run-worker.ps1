param(
    [int]$Port = 8080,
    [string]$WorkerId = "worker-$Port",
    [string]$DbUrl = "jdbc:postgresql://localhost:5432/fairhook",
    [string]$DbUser = "fairhook",
    [string]$DbPass = "fairhook",
    [bool]$BlockPrivateNetworks = $true
)

$ErrorActionPreference = "Stop"
if (-not $env:JAVA_HOME -or -not (Test-Path (Join-Path $env:JAVA_HOME "bin\java.exe"))) {
    throw "Set JAVA_HOME to a JDK 21 installation first, e.g. `$env:JAVA_HOME = 'C:\path\to\jdk-21'"
}
$javaHome = $env:JAVA_HOME

$root = Split-Path -Parent $PSScriptRoot
Push-Location $root
try {
    $jar = Get-ChildItem "target\fairhook-*.jar" -ErrorAction SilentlyContinue | Where-Object { $_.Name -notlike "*.original" } | Select-Object -First 1
    if (-not $jar) {
        .\mvnw.cmd -q package -DskipTests
        $jar = Get-ChildItem "target\fairhook-*.jar" | Where-Object { $_.Name -notlike "*.original" } | Select-Object -First 1
    }

    & "$javaHome\bin\java.exe" -jar $jar.FullName `
        "--server.port=$Port" `
        "--fairhook.worker-id=$WorkerId" `
        "--spring.datasource.url=$DbUrl" `
        "--spring.datasource.username=$DbUser" `
        "--spring.datasource.password=$DbPass" `
        "--fairhook.ssrf.block-private-networks=$BlockPrivateNetworks"
} finally {
    Pop-Location
}
