param(
  [Parameter(Mandatory=$true)][string]$Name,
  [Parameter(Mandatory=$true)][string]$Probe,
  [Parameter(Mandatory=$true)][string]$Docker
)
$ErrorActionPreference='Stop'
$sample=@{AtUTC=[DateTimeOffset]::UtcNow.ToString('o');Stage=$Name;CFree=[IO.DriveInfo]::new('C:/').AvailableFreeSpace;DFree=[IO.DriveInfo]::new('D:/').AvailableFreeSpace}
function Query([string]$Expression) {
  $query=[Uri]::EscapeDataString($Expression)
  Invoke-RestMethod -Uri ('http://localhost:9091/api/v1/query?query='+$query) -TimeoutSec 4
}
try {
  $sample.Prometheus=Query '{__name__=~"apex_.*|kafka_consumergroup_lag.*|go_memstats_heap_alloc_bytes|go_goroutines"}'
  $sample.ScrapeTimestamps=Query 'timestamp(label_replace({__name__=~"go_memstats_heap_alloc_bytes|go_goroutines",job="apex"}, "sample_metric", "$1", "__name__", "(.+)"))'
} catch { $sample.PrometheusError=$_.Exception.Message }
$sample.CanaryStartedUTC=[DateTimeOffset]::UtcNow.ToString('o')
try {
  $output=& $Probe
  $sample.CanaryExit=$LASTEXITCODE
  $sample.Canary=$output | ConvertFrom-Json
} catch { $sample.CanaryError=$_.Exception.Message }
$sample.CanaryFinishedUTC=[DateTimeOffset]::UtcNow.ToString('o')
try {
  $stats=& $Docker stats --no-stream --format '{{json .}}' apexanalytic-receiver-1 apexanalytic-indexer-1 apexanalytic-indexer-audit-1 apexanalytic-kafka-1 apexanalytic-elasticsearch-1 apexanalytic-vector-1
  if ($LASTEXITCODE -eq 0) {
    $sample.Docker=@($stats | ForEach-Object { $_ | ConvertFrom-Json })
  }
} catch { $sample.ResourceError=$_.Exception.Message }
$sample | ConvertTo-Json -Depth 15 -Compress
