param([string]$RunDirectory)

$ErrorActionPreference = 'Stop'
$clock = [Diagnostics.Stopwatch]::StartNew()
$limit = [TimeSpan]::FromMinutes(20)
$root = Split-Path $PSScriptRoot -Parent
. (Join-Path $PSScriptRoot 'benchmark-evidence.ps1')
if (-not $RunDirectory) {
  $RunDirectory = Join-Path $root ('artifacts/review-fixes/bounded-' + [DateTime]::UtcNow.ToString('yyyyMMdd-HHmmss-fff'))
}
$run = [IO.Path]::GetFullPath($RunDirectory)
if (Test-Path -LiteralPath $run) { throw "Run directory already exists: $run" }
New-Item -ItemType Directory -Path $run | Out-Null
$statusFile = Join-Path $run 'status.json'
$stages = [Collections.Generic.List[object]]::new()
$started = [DateTime]::UtcNow
$inventory = Get-Content -Raw (Join-Path $PSScriptRoot 'benchmark-inventory.json') | ConvertFrom-Json

function Save-Status([string]$State) {
  Write-BenchmarkStatus $statusFile ([ordered]@{
    State = $State
    StartedUTC = $started.ToString('o')
    ElapsedSeconds = [Math]::Round($clock.Elapsed.TotalSeconds, 3)
    BudgetSeconds = $limit.TotalSeconds
    EnduranceSeconds = 900
    Stages = $stages.ToArray()
  } | ConvertTo-Json -Depth 5)
}

function Run-Stage([string]$Name, [string]$Command, [string[]]$Arguments, [string[]]$Variants = @()) {
  $log = Join-Path $run "$Name.log"
  $stderr = Join-Path $run "$Name.stderr.log"
  $entry = [ordered]@{ Name = $Name; State = 'running'; Seconds = 0; Log = "$Name.log"; Stderr = "$Name.stderr.log" }
  $stages.Add($entry)
  Save-Status 'running'
  $wall = [Diagnostics.Stopwatch]::StartNew()
  try {
    # Reserve five seconds for terminating a timed-out process tree and writing evidence.
    $remaining = [int][Math]::Floor(($limit - $clock.Elapsed).TotalMilliseconds - 5000)
    if ($remaining -le 0) { throw 'Time budget exhausted' }
    Write-Host "Running $Name"
    $proc = Start-Process -FilePath $Command -ArgumentList $Arguments -WorkingDirectory $root -WindowStyle Hidden -PassThru `
      -RedirectStandardOutput $log -RedirectStandardError $stderr
    try {
      [void]$proc.Handle
      if (-not $proc.WaitForExit($remaining)) {
        & "$env:SystemRoot/System32/taskkill.exe" /PID $proc.Id /T /F 2>&1 | Out-Null
        throw "$Name reached the time budget"
      }
      $proc.Refresh()
      if ($proc.ExitCode -ne 0) { throw "$Name exited with $($proc.ExitCode). See $log and $stderr" }
    } finally {
      $proc.Dispose()
    }
    if ($Variants.Count -gt 0) {
      $counts = Get-BenchmarkCounts (Get-Content -LiteralPath $log)
      Assert-BenchmarkInventory $counts $Variants 16 1
      $entry.Variants = $counts.Count
    }
    $entry.State = 'passed'
  } catch {
    $entry.State = 'failed'
    $entry.Error = $_.Exception.Message
    throw
  } finally {
    $entry.Seconds = [Math]::Round($wall.Elapsed.TotalSeconds, 3)
    Save-Status 'running'
  }
}

$env:GOCACHE = Join-Path $root '.cache/build'
$env:GOMODCACHE = Join-Path $root '.cache/mod'
$env:GOPROXY = 'off'
$env:GOMAXPROCS = '16'
$env:APEX_MOCK_ARTIFACTS = ''
$version = (Select-String -Path (Join-Path $root 'go.mod') -Pattern '^go (\S+)$').Matches[0].Groups[1].Value
$pinned = Join-Path $env:GOMODCACHE "golang.org/toolchain@v0.0.1-go$version.windows-amd64/bin/go.exe"
$go = if (Test-Path -LiteralPath $pinned) { $env:GOTOOLCHAIN = 'local'; $pinned } else { (Get-Command go.exe).Source }
$powershell = (Get-Process -Id $PID).Path

try {
  Run-Stage 'unit' $go @('test','-json','-count=1','./...')
  Run-Stage 'build' $go @('build','./cmd/...')
  Run-Stage 'vet' $go @('vet','./...')
  Run-Stage 'integration-compile' $go @('test','-run=^$','-tags=integration,benchmarkintegration','./integration')
  foreach ($script in @('test-benchmark-evidence','test-recover-source')) {
    Run-Stage $script $powershell @('-NoProfile','-NonInteractive','-ExecutionPolicy','Bypass','-File',('"' + (Join-Path $PSScriptRoot "$script.ps1") + '"'))
  }
  $fuzz = @('-run=^$','-fuzztime=10s','-parallel=4')
  Run-Stage 'fuzz-parse' $go (@('test','./internal/event','-fuzz=^FuzzParse$') + $fuzz)
  Run-Stage 'fuzz-ingest' $go (@('test','./internal/ingest','-fuzz=^FuzzBoundedTransport$') + $fuzz)
  Run-Stage 'fuzz-bulk' $go (@('test','./internal/elasticsearch','-fuzz=^FuzzBulkResponse$') + $fuzz)
  $bench = @('-run=^$','-benchtime=1x','-count=1','-benchmem','-cpu=16')
  Run-Stage 'legacy-parse' $go (@('test','./internal/event','-bench=^BenchmarkParse$') + $bench) $inventory.'legacy-parse'
  Run-Stage 'BEN-components' $go (@('test','./internal/benchmarks','-bench=^BenchmarkBEN') + $bench) $inventory.'BEN-components'
  $source = $inventory.'BEN05-06' + $inventory.BEN07 + $inventory.BEN08
  Run-Stage 'BEN-source' $go (@('test','-tags=benchmarkstorage','./pkg/source','-bench=^BenchmarkBEN0[5-8]') + $bench) $source
  Run-Stage 'BEN23' $go (@('test','-tags=benchmarkstorage','./cmd/loadtest','-bench=^BenchmarkBEN23') + $bench) $inventory.BEN23
  Run-Stage 'mock-smoke' $go @('test','-tags=benchmarkstorage','./cmd/loadtest','-run=^TestMockPipelineSmoke$','-count=1','-timeout=25s','-v')
  if (($limit - $clock.Elapsed).TotalMinutes -lt 16) { throw 'Insufficient time for the 15-minute workload and reconciliation' }
  $env:APEX_MOCK_ARTIFACTS = $run
  Run-Stage 'mock-endurance' $go @('test','-tags=benchmarkstorage','./cmd/loadtest','-run=^TestMockPipelineEndurance$','-count=1','-timeout=17m','-v')
  Save-Status 'passed'
  Write-Host "Evidence written to $run"
} catch {
  Save-Status 'failed'
  throw
}
