# Build the UI for production.
# Requires Node.js to be installed (dev machine only).
# The built files in ui/dist/ are committed to the repo.

$ErrorActionPreference = 'Stop'

Push-Location (Join-Path $PSScriptRoot '..\ui')

try {
    Write-Host "Installing dependencies..." -ForegroundColor Cyan
    npm install

    Write-Host "Building UI..." -ForegroundColor Cyan
    npm run build

    Write-Host ""
    Write-Host "UI built successfully. Files in ui/dist/" -ForegroundColor Green
    Write-Host "Commit ui/dist/ to include in deployments." -ForegroundColor Yellow
}
finally {
    Pop-Location
}
