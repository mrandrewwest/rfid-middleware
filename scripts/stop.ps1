# Stop all services
$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot

Write-Host "=== Stopping RFID Middleware ===" -ForegroundColor Cyan

Push-Location $ProjectRoot
try {
    docker compose down
    Write-Host "All services stopped." -ForegroundColor Green
} finally {
    Pop-Location
}
