# Start all services
$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot

Write-Host "=== Starting RFID Middleware ===" -ForegroundColor Cyan

Push-Location $ProjectRoot
try {
    docker compose up -d
    Write-Host "Services started. API available at http://localhost:8000" -ForegroundColor Green
    Write-Host "Use 'docker compose logs -f middleware' to tail logs" -ForegroundColor Gray
} finally {
    Pop-Location
}
