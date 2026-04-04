param(
    [ValidateSet("ingest", "normalizer", "aggregator", "all")]
    [string]$Service = "all",

    [bool]$Follow = $true,

    [int]$Tail = 100
)

$composeDir = Join-Path $PSScriptRoot "deploy/docker"
Set-Location $composeDir

$args = @("compose", "logs")

if ($Follow) {
    $args += "-f"
}

$args += "--tail"
$args += "$Tail"

if ($Service -ne "all") {
    $args += $Service
}

& docker @args
