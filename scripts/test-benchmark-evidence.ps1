$ErrorActionPreference='Stop'
. (Join-Path $PSScriptRoot 'benchmark-evidence.ps1')

$statusPath=Join-Path ([IO.Path]::GetTempPath()) ('bench-status-'+[Guid]::NewGuid().ToString('N')+'.json')
try {
  Write-BenchmarkStatus $statusPath '{"Status":"running"}'
  $share=[IO.FileShare]::ReadWrite -bor [IO.FileShare]::Delete
  $oldReader=[IO.StreamReader]::new([IO.File]::Open($statusPath,[IO.FileMode]::Open,[IO.FileAccess]::Read,$share))
  try {
    Write-BenchmarkStatus $statusPath '{"Status":"complete"}'
    $old=$oldReader.ReadToEnd() | ConvertFrom-Json
    $current=[IO.File]::ReadAllText($statusPath) | ConvertFrom-Json
    if ($old.Status -ne 'running' -or $current.Status -ne 'complete') {
      throw 'An open reader did not retain a consistent status snapshot'
    }
  } finally {
    $oldReader.Dispose()
  }
} finally {
  foreach ($file in @($statusPath,$statusPath+'.previous',$statusPath+'.next')) {
    if ([IO.File]::Exists($file)) { [IO.File]::Delete($file) }
  }
}

function Assert-Rejected([scriptblock]$Check) {
  try { & $Check } catch { return }
  throw 'Expected the gate to reject its input'
}

$variants=@('BenchmarkA/child','BenchmarkB')
$lines=@('BenchmarkA/child-16 100 123 ns/op','BenchmarkB-16 100 234 ns/op')
Assert-BenchmarkInventory @(Get-BenchmarkCounts $lines) $variants 16 1
Assert-Rejected { Assert-BenchmarkInventory @(Get-BenchmarkCounts $lines[0]) $variants 16 1 }
Assert-Rejected { Assert-BenchmarkInventory @(Get-BenchmarkCounts ($lines+$lines[0])) $variants 16 1 }
Assert-Rejected { Assert-BenchmarkInventory @(Get-BenchmarkCounts ($lines -replace '16','8')) $variants 16 1 }

$start=[DateTimeOffset]::UtcNow
function New-Sample([int]$Second,[bool]$CanaryOK=$true) {
  $at=$start.AddSeconds($Second)
  $metrics=@()
  $timestamps=@()
  foreach ($instance in @('receiver:9090','indexer:9090','indexer-audit:9090')) {
    foreach ($name in @('go_memstats_heap_alloc_bytes','go_goroutines')) {
      $metrics+=@{metric=@{instance=$instance;__name__=$name};value=@(0,'8')}
      $timestamps+=@{metric=@{instance=$instance;sample_metric=$name};value=@(0,[string]$at.ToUnixTimeSeconds())}
    }
  }
  return @{
    AtUTC=$at.ToString('o')
    CanaryStartedUTC=$at.ToString('o')
    CanaryFinishedUTC=$at.AddSeconds(1).ToString('o')
    Canary=@{Success=$CanaryOK;Seconds=1}
    CanaryExit=[int](-not $CanaryOK)
    Prometheus=@{status='success';data=@{result=$metrics}}
    ScrapeTimestamps=@{status='success';data=@{result=$timestamps}}
  }
}
$sample=New-Sample 0
Assert-EnduranceResources $sample
$sample.Prometheus.data.result=@($sample.Prometheus.data.result[1..5])
Assert-Rejected { Assert-EnduranceResources $sample }
$sample=New-Sample 0
$sample.ScrapeTimestamps.data.result[0].value[1]=[string]$start.AddMinutes(-2).ToUnixTimeSeconds()
Assert-Rejected { Assert-EnduranceResources $sample }
$sample=New-Sample 0
$sample.Prometheus.data.result[1].value[1]='513'
Assert-Rejected { Assert-EnduranceResources $sample }

$samples=@((New-Sample 0),(New-Sample 15 $false),(New-Sample 40),(New-Sample 55),(New-Sample 70))
$faults=@(@{PausedUTC=$start.AddSeconds(12);RestoredUTC=$start.AddSeconds(17)})
Assert-WorkloadSamples $samples $start 75 $faults $true
Assert-Rejected { Assert-WorkloadSamples $samples $start 75 @() $true }
Assert-Rejected { Assert-WorkloadSamples @($samples[0],$samples[4]) $start 75 $faults $true }
Assert-Rejected { Assert-WorkloadSamples @($samples[0],$samples[1],$samples[2]) $start 75 $faults $true }

# Use the runner's actual load flow with fake process milestones. A sample stays
# outstanding while the second callback runs, so cleanup must remain callable.
$tokens=$null;$errors=$null
$runner=[Management.Automation.Language.Parser]::ParseFile((Join-Path $PSScriptRoot 'run-benchmarks.ps1'),[ref]$tokens,[ref]$errors)
if ($errors.Count) { throw $errors[0] }
$definition=$runner.Find({param($node) $node -is [Management.Automation.Language.FunctionDefinitionAst] -and $node.Name -eq 'Run-Load'},$true)
Invoke-Expression $definition.Extent.Text
function Save-State($Status) {}
function Load-Arguments { return @() }
function Start-Owned { return @{HasExited=$false} }
function Start-Sample { return @{At=[DateTime]::UtcNow;Process=@{HasExited=$false}} }
function Finish-Sample { $script:observedFinish=$true }
function Wait-Owned($Process,$Timeout,$During) {
  & $During
  & $During
  return 0
}
function Assert-Load {}
$script:runPath=$PSScriptRoot
$script:results=New-Object Collections.Generic.List[object]
$script:ticks=0
$script:observedFinish=$false
Run-Load 'test-control' 100 '5s' 5 $false @() {
  $script:ticks++
  if ($script:observedFinish) { throw 'Fault control was delayed by observation' }
}
if ($script:ticks -ne 2 -or -not $script:observedFinish) { throw 'Fault control did not continue during observation' }

Write-Output 'Benchmark inventory, sample gates and fault control regressions passed.'
