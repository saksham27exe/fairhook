param(
    [string]$PostgresBin = "C:\Program Files\PostgreSQL\17\bin",
    [string]$DataDir = "$env:LOCALAPPDATA\fairhook-pgdata",
    [int]$Port = 5432
)

$ErrorActionPreference = "Stop"

if (-not (Test-Path "$PostgresBin\initdb.exe")) {
    Write-Host "PostgreSQL binaries not found at '$PostgresBin'." -ForegroundColor Yellow
    Write-Host "Install PostgreSQL 16/17 natively (EDB Windows installer or zip binaries) and pass -PostgresBin <path-to-bin>."
    exit 1
}

if (-not (Test-Path $DataDir)) {
    & "$PostgresBin\initdb.exe" -D $DataDir -U postgres -A trust --encoding=UTF8 --locale=C
}

$logFile = Join-Path $DataDir "postgres.log"
& "$PostgresBin\pg_ctl.exe" -D $DataDir -l $logFile -o "-p $Port" start

& "$PostgresBin\psql.exe" -U postgres -h 127.0.0.1 -p $Port -c "DO `$`$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'fairhook') THEN CREATE ROLE fairhook WITH LOGIN PASSWORD 'fairhook'; END IF; END `$`$;"
& "$PostgresBin\psql.exe" -U postgres -h 127.0.0.1 -p $Port -tc "SELECT 1 FROM pg_database WHERE datname = 'fairhook'" | Select-String -Quiet "1"
if (-not $?) {
    & "$PostgresBin\createdb.exe" -U postgres -h 127.0.0.1 -p $Port -O fairhook fairhook
}

Write-Host "PostgreSQL ready at jdbc:postgresql://127.0.0.1:$Port/fairhook (user=fairhook password=fairhook)" -ForegroundColor Green
