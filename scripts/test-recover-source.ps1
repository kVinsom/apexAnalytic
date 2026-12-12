$ErrorActionPreference='Stop'
$fake=@{Requests=@();Exit=0}
$dockerFixture = {
  $fake.Requests+=@($args -join ' ')
  $global:LASTEXITCODE=if($fake.Exit -ne 0 -and ($null -eq $fake.FailVerb -or $args -contains $fake.FailVerb)){$fake.Exit}else{0}
}.GetNewClosure()
Set-Item Function:\docker $dockerFixture
$script:restoreToken=$env:APEX_AGENT_TOKEN
$script:restorePattern=$env:APEX_SOURCE_GLOB
$script:restoreScan=$env:APEX_RESCAN_RETAINED
try {
  $env:APEX_AGENT_TOKEN='owned-test-fixture'
  $entry=Join-Path $PSScriptRoot 'recover-source.ps1'
  & $entry -Pattern '/logs/incident*.ndjson' | Out-Null
  if ($env:APEX_SOURCE_GLOB -ne '/logs/incident*.ndjson' -or $env:APEX_RESCAN_RETAINED -ne 'true') {
    throw 'Rescan did not select the requested retained files'
  }
  & $entry -Complete | Out-Null
  if ($env:APEX_SOURCE_GLOB -ne '/logs/*.ndjson' -or $env:APEX_RESCAN_RETAINED -ne 'false') {
    throw 'Completion did not restore normal collection'
  }
  $expected=@('compose --profile agent stop vector','compose --profile agent up -d --no-deps vector')*2
  if (($fake.Requests -join '|') -ne ($expected -join '|')) { throw 'Unexpected collector command sequence' }
  $fake.Exit=42
  $failed=$false
  try { & $entry -Complete | Out-Null } catch { $failed=$true }
  if (-not $failed -or $fake.Requests.Count -ne 5) { throw 'Failed stop was ignored' }
  $fake.FailVerb='up'
  $failed=$false
  try { & $entry -Complete | Out-Null } catch { $failed=$true }
  if (-not $failed -or $fake.Requests.Count -ne 7) { throw 'Failed start was ignored' }
} finally {
  $env:APEX_AGENT_TOKEN=$script:restoreToken
  $env:APEX_SOURCE_GLOB=$script:restorePattern
  $env:APEX_RESCAN_RETAINED=$script:restoreScan
}
Write-Output 'Rescan and noninteractive completion regressions passed.'
