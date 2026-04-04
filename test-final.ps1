$ErrorActionPreference = "Stop"

Write-Host "====== PIPELINE TEST WITH FIX ======"
Write-Host ""

$headers = @{
    "Content-Type" = "application/json"
}

$body = @{
    logs = @(
        @{
            timestamp = (Get-Date).ToUniversalTime().ToString("o")
            service   = "payment"
            severity  = "ERROR"
            message   = "Database connection timeout"
            trace_id  = "t1"
            host      = "node-1"
        },
        @{
            timestamp = (Get-Date).ToUniversalTime().AddSeconds(2).ToString("o")
            service   = "payment"
            severity  = "ERROR"
            message   = "DB connection timed out"
            trace_id  = "t2"
            host      = "node-2"
        }
    )
} | ConvertTo-Json -Depth 10

Write-Host "Step 1: SEND BATCH"
Write-Host "Sending 2 logs to ingest service..."
$ingestResponse = Invoke-WebRequest -Uri "http://localhost:8080/api/v1/logs" -Method POST -Headers $headers -Body $body -UseBasicParsing
$ingestData = $ingestResponse.Content | ConvertFrom-Json

Write-Host "Status: $($ingestResponse.StatusCode)"
Write-Host "Accepted: $($ingestData.accepted) logs"
Write-Host "Response: $($ingestData.status)"
Write-Host ""

Write-Host "Step 2: WAIT FOR PROCESSING"
Write-Host "Waiting 5 seconds for pipeline to process..."
Start-Sleep -Seconds 5

Write-Host ""
Write-Host "Step 3: CHECK INCIDENTS"
Write-Host "Fetching incidents from aggregator..."
$incidentResponse = Invoke-WebRequest "http://localhost:8090/api/v1/incidents" -UseBasicParsing
$incidentData = $incidentResponse.Content | ConvertFrom-Json

Write-Host "Response Status: $($incidentResponse.StatusCode)"
Write-Host "Total Incidents: $($incidentData.count)"

if ($incidentData.count -gt 0) {
    Write-Host ""
    Write-Host "SUCCESS: INCIDENTS CREATED"
    $incidentData.incidents | ForEach-Object {
        Write-Host ""
        Write-Host "Incident ID: $($_.id)"
        Write-Host "Clustered Logs: $($_.log_ids.Count)"
        Write-Host "Service: $($_.service)"
    }
} else {
    Write-Host ""
    Write-Host "No incidents created yet"
    Write-Host "This may indicate the normalizer is still not processing messages"
}

Write-Host ""
Write-Host "====== TEST COMPLETE ======"
