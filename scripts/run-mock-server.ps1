param(
    [int]$Port = 9090
)

$ErrorActionPreference = "Stop"
if (-not $env:JAVA_HOME -or -not (Test-Path (Join-Path $env:JAVA_HOME "bin\java.exe"))) {
    throw "Set JAVA_HOME to a JDK 21 installation first, e.g. `$env:JAVA_HOME = 'C:\path\to\jdk-21'"
}
$javaHome = $env:JAVA_HOME

$root = Split-Path -Parent $PSScriptRoot
Push-Location $root
try {
    if (-not (Test-Path "target\classes\io\fairhook\mock\MockWebhookServer.class")) {
        .\mvnw.cmd -q compile
    }
    & "$javaHome\bin\java.exe" -cp "target\classes" io.fairhook.mock.MockWebhookServer "--port=$Port"
} finally {
    Pop-Location
}
