$ErrorActionPreference = "Stop"

function Wait-Url {
    param(
        [Parameter(Mandatory = $true)][string]$Url,
        [int]$MaxAttempts = 30,
        [int]$DelaySeconds = 2
    )

    for ($i = 1; $i -le $MaxAttempts; $i++) {
        try {
            $resp = Invoke-WebRequest -Uri $Url -UseBasicParsing -TimeoutSec 5
            if ($resp.StatusCode -ge 200 -and $resp.StatusCode -lt 500) {
                Write-Host "OK: $Url ($($resp.StatusCode))"
                return $true
            }
        } catch {
            Write-Host "Waiting for $Url (attempt $i/$MaxAttempts)..."
        }
        Start-Sleep -Seconds $DelaySeconds
    }

    throw "Timeout waiting for $Url"
}

function Ensure-JsonPost {
    param(
        [Parameter(Mandatory = $true)][string]$Url,
        [Parameter(Mandatory = $true)][string]$Body
    )

    $resp = Invoke-WebRequest -Uri $Url -Method POST -ContentType "application/json" -Body $Body -UseBasicParsing
    Write-Host "POST $Url -> $($resp.StatusCode)"
}

$repoRoot = $PSScriptRoot
$composeDir = Join-Path $repoRoot "deploy/docker"

Write-Host "== Interview preflight start =="
Set-Location $composeDir

Write-Host "Starting Docker stack..."
docker compose up -d | Out-Host

Write-Host "Waiting for key endpoints..."
Wait-Url -Url "http://localhost:8080/health" -MaxAttempts 40 -DelaySeconds 2 | Out-Null
Wait-Url -Url "http://localhost:8090/health" -MaxAttempts 40 -DelaySeconds 2 | Out-Null

Write-Host "Sending warm-up ingestion request..."
$warmup = @'
{
  "logs": [
    {
      "service": "payment",
      "severity": "ERROR",
      "message": "Interview warmup timeout"
    },
    {
      "service": "orders",
      "severity": "ERROR",
      "message": "Interview warmup connection refused"
    }
  ]
}
'@
Ensure-JsonPost -Url "http://localhost:8080/api/v1/logs" -Body $warmup

Write-Host "Checking incidents endpoint..."
$inc = Invoke-RestMethod -Uri "http://localhost:8090/api/v1/incidents" -Method GET
Write-Host "Incident count: $($inc.count)"

Write-Host "Checking full-text search endpoint..."
$searchBody = '{"query":"timeout","severity":"error","limit":5}'
$search = Invoke-RestMethod -Uri "http://localhost:8090/api/v1/search" -Method POST -ContentType "application/json" -Body $searchBody
Write-Host "Search count: $($search.count)"

Write-Host "Checking semantic endpoint..."
$semBody = '{"text":"database connection problem","top_k":5}'
$sem = Invoke-RestMethod -Uri "http://localhost:8090/api/v1/search/semantic" -Method POST -ContentType "application/json" -Body $semBody
Write-Host "Semantic count: $($sem.count)"
if ($sem.fallback) {
    Write-Host "Semantic mode: $($sem.fallback)"
}

Write-Host "== Preflight complete. Demo is ready =="
