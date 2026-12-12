param([string]$Url = 'http://localhost:5601')
$ErrorActionPreference = 'Stop'
$headers = @{'kbn-xsrf'='apex-bootstrap'}
if ($env:KIBANA_API_KEY) { $headers.Authorization = "ApiKey $env:KIBANA_API_KEY" }
$body = @{
  override = $true
  data_view = @{
    id = 'apex-v1'
    title = 'apex-v1-*'
    name = 'apexAnalytic events'
    timeFieldName = '@timestamp'
    allowNoIndex = $true
  }
} | ConvertTo-Json -Depth 8
$result = Invoke-RestMethod -Method Post -Uri "$Url/api/data_views/data_view" -Headers $headers -ContentType 'application/json' -Body $body
if ($result.data_view.id -ne 'apex-v1') { throw 'Unexpected data view response' }
Write-Output 'Created or updated apex-v1 data view with occurrence time @timestamp.'
