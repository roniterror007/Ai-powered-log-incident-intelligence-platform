$ErrorActionPreference = "Stop"

$headers = @{"Content-Type" = "application/json"}

$body = @{
  logs = @(
    @{
      timestamp = "2024-03-09T14:40:00Z"
      service = "payment"
      severity = "ERROR"
      message = "Database connection timeout"
      trace_id = "t1"
      host = "node-1"
    },
    @{
      timestamp = "2024-03-09T14:40:05Z"
      service = "orders"
      severity = "ERROR"
      message = "DB connection timed out"
      trace_id = "t2"
      host = "node-2"
    }
  )
} | ConvertTo-Json -Depth 10

Write-Host "Sending batch request..."
Write-Host "Body: $body"

try {
  $response = Invoke-WebRequest -Uri "http://localhost:8080/api/v1/logs" -Method POST -Headers $headers -Body $body -UseBasicParsing
  Write-Host "Status: $($response.StatusCode)"
  Write-Host "Response: $($response.Content)"
} catch {
  Write-Host "Error: $_"
  Write-Host "Response: $($_.Exception.Response.StatusCode)"
}
