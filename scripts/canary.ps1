param(
  [string]$Receiver='http://localhost:8080',
  [string]$Elasticsearch='http://localhost:9200',
  [string]$Site='demo',
  [int]$DeadlineSeconds=30
)
$ErrorActionPreference='Stop'
if (-not $env:APEX_AGENT_TOKEN) { throw 'Set APEX_AGENT_TOKEN for the scoped canary source' }
$eventId=[Guid]::NewGuid().ToString()
$now=[DateTime]::UtcNow.ToString('o')
$event=@{schema_version=1;'@timestamp'=$now;site_id=$Site;service=@{name='canary'};host=@{id='canary'};event=@{id=$eventId;created=$now;dataset='canary'};apex=@{log_type='application'};log=@{level='info'};message='Synthetic visibility canary'}
$json=ConvertTo-Json -InputObject $event -Depth 8 -Compress
Invoke-WebRequest -UseBasicParsing -Method Post -Uri "$Receiver/v1/events" -Headers @{Authorization="Bearer $env:APEX_AGENT_TOKEN"} -ContentType 'application/x-ndjson' -Body ([Text.Encoding]::UTF8.GetBytes($json+"`n")) | Out-Null
$query=@{query=@{bool=@{filter=@(@{term=@{'event.event.id'=$eventId}},@{term=@{'event.site_id'=$Site}})}}} | ConvertTo-Json -Depth 10 -Compress
$until=[DateTime]::UtcNow.AddSeconds($DeadlineSeconds)
$headers=@{}
if($env:ES_API_KEY){$headers.Authorization="ApiKey $env:ES_API_KEY"}
while([DateTime]::UtcNow -lt $until){
  try {
    $found=Invoke-RestMethod -Method Post -Uri "$Elasticsearch/apex-v1-canary-*/_search" -Headers $headers -ContentType 'application/json' -Body $query
    if($found.hits.total.value -eq 1){Write-Output "Searchable canary $eventId";exit 0}
  } catch { Write-Verbose 'Search not available yet' }
  Start-Sleep -Milliseconds 500
}
throw "Centrally accepted canary $eventId did not become searchable within $DeadlineSeconds seconds"
