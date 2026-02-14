$ErrorActionPreference = "Stop"

# Step 1: Send batch of logs
Write-Host "Step 1: Sending batch of logs..." -ForegroundColor Cyan
$headers = @{"Content-Type" = "application/json"}

$body = @{
  logs = @(
    @{
      timestamp = (Get-Date).ToUniversalTime().ToString("o")
      service = "payment"
      severity = "ERROR"
      message = "Database connection timeout"
      trace_id = "test1"
      host = "node-1"
    },
    @{
      timestamp = (Get-Date).ToUniversalTime().AddSeconds(2).ToString("o")
      service = "payment"
      severity = "ERROR"
      message = "DB connection timed out"
      trace_id = "test2"
      host = "node-2"
    }
  )
} | ConvertTo-Json -Depth 10

$response = Invoke-WebRequest -Uri "http://localhost:8080/api/v1/logs" -Method POST -Headers $headers -Body $body -UseBasicParsing
$ingest_result = $response.Content | ConvertFrom-Json
Write-Host "Ingest Response: $($ingest_result | ConvertTo-Json)" -ForegroundColor Green

# Step 2: Wait for processing
Write-Host "`nStep 2: Waiting for pipeline processing (3 seconds)..." -ForegroundColor Cyan
Start-Sleep -Seconds 3

# Step 3: Check incidents
Write-Host "`nStep 3: Checking for incidents..." -ForegroundColor Cyan
$incidents_response = Invoke-WebRequest "http://localhost:8090/api/v1/incidents" -UseBasicParsing -ErrorAction SilentlyContinue
$incidents = $incidents_response.Content | ConvertFrom-Json
Write-Host "Incidents Response: $($incidents | ConvertTo-Json)" -ForegroundColor Green

if ($incidents.count -gt 0) {
  Write-Host "`n✓ SUCCESS! Pipeline is working. Found $($incidents.count) incidents" -ForegroundColor Green
  Write-Host ($incidents.incidents | ConvertTo-Json) -ForegroundColor Green
} else {
  Write-Host "`n✗ No incidents found yet. Pipeline may still be processing or there's an issue." -ForegroundColor Yellow
}
