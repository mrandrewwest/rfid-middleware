# Setup script — prepares environment and builds containers
param(
    [switch]$Force
)

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot

Write-Host "=== RFID Middleware Setup ===" -ForegroundColor Cyan

# Copy .env.example to .env if it doesn't exist (or if -Force)
$envFile = Join-Path $ProjectRoot ".env"
$envExample = Join-Path $ProjectRoot ".env.example"

if (-not (Test-Path $envFile) -or $Force) {
    Copy-Item $envExample $envFile
    Write-Host "Created .env from .env.example" -ForegroundColor Green
} else {
    Write-Host ".env already exists (use -Force to overwrite)" -ForegroundColor Yellow
}

# Build Docker images
Write-Host "Building Docker images..." -ForegroundColor Cyan
Push-Location $ProjectRoot
try {
    docker compose build
    Write-Host "Build complete!" -ForegroundColor Green
} finally {
    Pop-Location
}
