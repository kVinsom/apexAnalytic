[CmdletBinding(DefaultParameterSetName='Rescan')]
param(
  [Parameter(Mandatory=$true,ParameterSetName='Rescan')][string]$Pattern,
  [Parameter(Mandatory=$true,ParameterSetName='Complete')][switch]$Complete
)
$ErrorActionPreference='Stop'
if(-not $Complete -and (-not $Pattern.StartsWith('/logs/') -or $Pattern.Contains('..'))){throw 'Select retained files under /logs/ for this incident'}
if(-not $env:APEX_AGENT_TOKEN){throw 'Set the scoped APEX_AGENT_TOKEN and AGENTS_JSON before recovery'}
# Recreate only the agent, preserve its volume and source files, and keep all IDs.
# Stop first to ensure there is one checkpoint/buffer owner.
docker compose --profile agent stop vector
if($LASTEXITCODE -ne 0){throw 'Agent stop failed'}
$env:APEX_SOURCE_GLOB=$Pattern
$env:APEX_RESCAN_RETAINED='true'
if($Complete){$env:APEX_SOURCE_GLOB='/logs/*.ndjson';$env:APEX_RESCAN_RETAINED='false'}
docker compose --profile agent up -d --no-deps vector
if($LASTEXITCODE -ne 0){throw 'Source rescan start failed'}
if($Complete){Write-Output 'Normal checkpoint-based collection restored.'}else{Write-Output 'Retained source rescan started. Reconcile source IDs and content against Kafka/ES/DLQ before restoring normal collection or removing files.'}
