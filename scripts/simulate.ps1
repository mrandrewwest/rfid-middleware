# Run the RFID tag read simulator with configurable settings.
#
# Usage:
#   .\scripts\simulate.ps1
#   .\scripts\simulate.ps1 -Rate 500 -NumTags 200 -Duration 60
#   .\scripts\simulate.ps1 -Readers reader-dock-1,reader-dock-2 -BatchSize 5

param(
    [string]$BrokerHost = "localhost",
    [int]$BrokerPort    = 1883,
    [string[]]$Readers  = @("sim-reader-01", "sim-reader-02"),
    [int]$NumTags       = 50,
    [float]$Rate        = 100,
    [int]$BatchSize     = 1,
    [int]$Duration      = 0
)

$argsList = @(
    "-m", "rfid_middleware.tools.cli",
    "--broker-host", $BrokerHost,
    "--broker-port", $BrokerPort,
    "--readers"
) + $Readers + @(
    "--num-tags",   $NumTags,
    "--rate",       $Rate,
    "--batch-size", $BatchSize
)

if ($Duration -gt 0) {
    $argsList += "--duration", $Duration
}

& python @argsList
