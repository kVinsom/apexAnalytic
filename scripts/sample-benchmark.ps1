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
  $start = [Diagnostics.ProcessStartInfo]::new()
  $start.FileName = $Docker
  $start.Arguments = 'stats --no-stream --format "{{json .}}" apexanalytic-receiver-1 apexanalytic-indexer-1 apexanalytic-indexer-audit-1 apexanalytic-kafka-1 apexanalytic-elasticsearch-1 apexanalytic-vector-1'
  $start.UseShellExecute = $false
  $start.CreateNoWindow = $true
  $start.RedirectStandardOutput = $true
  $start.RedirectStandardError = $true
  $stats = [Diagnostics.Process]::Start($start)
  try {
    $output = $stats.StandardOutput.ReadToEndAsync()
    $errors = $stats.StandardError.ReadToEndAsync()
    if (-not $stats.WaitForExit(5000)) {
      try { $stats.Kill() } catch [InvalidOperationException] {}
      throw 'Docker stats exceeded five seconds'
    }
    if ($stats.ExitCode -ne 0) {
      $errorText = $errors.GetAwaiter().GetResult().Trim()
      throw "Docker stats exited with code $($stats.ExitCode). $errorText"
    }
    $sample.Docker = @($output.GetAwaiter().GetResult() -split '\r?\n' |
      Where-Object { $_ } | ForEach-Object { $_ | ConvertFrom-Json })
  } finally {
    $stats.Dispose()
  }
} catch { $sample.ResourceError=$_.Exception.Message }
$sample | ConvertTo-Json -Depth 15 -Compress
