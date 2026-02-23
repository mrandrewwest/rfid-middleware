param(
    [switch]$Integration,
    [switch]$All,
    [switch]$Coverage
)

# Run unit tests only (default), integration only, or all tests.
#
# Usage:
#   .\scripts\test.ps1                  # unit tests only (default)
#   .\scripts\test.ps1 -Integration     # integration tests only (requires Docker stack running)
#   .\scripts\test.ps1 -All             # all tests (unit + integration)
#   .\scripts\test.ps1 -Coverage        # unit tests with HTML coverage report

$ErrorActionPreference = "Stop"

# Build the marker expression
if ($All) {
    $MarkerArgs = @()   # no -m filter — run everything
} elseif ($Integration) {
    $MarkerArgs = @("-m", "integration")
} else {
    $MarkerArgs = @("-m", "not integration")
}

# Build the coverage args
if ($Coverage) {
    $CoverageArgs = @("--cov=rfid_middleware", "--cov-report=html", "--cov-report=term-missing")
} else {
    $CoverageArgs = @()
}

$Command = @("pytest") + $MarkerArgs + $CoverageArgs

Write-Host "Running: $($Command -join ' ')" -ForegroundColor Cyan

& $Command[0] $Command[1..$Command.Length]
