function Write-BenchmarkStatus([string]$Path,[string]$Json) {
  $next = $Path + '.next'
  [IO.File]::WriteAllText($next,$Json,[Text.UTF8Encoding]::new($false))
  if (-not [IO.File]::Exists($Path)) {
    [IO.File]::Move($next,$Path)
    return
  }
  # Readers may briefly hold a Windows handle that denies replacement.
  for ($attempt=0; $attempt -lt 50; $attempt++) {
    try {
      [IO.File]::Replace($next,$Path,($Path+'.previous'))
      return
    } catch [IO.IOException] {
      if ($attempt -eq 49) { throw }
      Start-Sleep -Milliseconds 20
    }
  }
}

function Get-BenchmarkCounts([string[]]$Lines) {
  return @($Lines | ForEach-Object {
    if ($_ -cmatch '^(Benchmark\S+)\s+\d+\s+[\d.]+ ns/op') { $Matches[1] }
  } | Group-Object -CaseSensitive | Select-Object Name,Count)
}

function Assert-BenchmarkInventory([object[]]$Counts,[string[]]$Variants,[int]$CPU,[int]$Repetitions) {
  if ($Variants.Count -eq 0 -or $Counts.Count -ne $Variants.Count) {
    throw "Expected $($Variants.Count) benchmark variants, observed $($Counts.Count)"
  }
  $expected = [Collections.Generic.HashSet[string]]::new([StringComparer]::Ordinal)
  foreach ($name in $Variants) {
    $fullName = if ($CPU -eq 1) { $name } else { "$name-$CPU" }
    if (-not $expected.Add($fullName)) { throw "Duplicate inventory entry $fullName" }
  }
  foreach ($item in $Counts) {
    if (-not $expected.Remove($item.Name) -or $item.Count -ne $Repetitions) {
      throw "Unexpected variant or sample count: $($item.Name) ($($item.Count))"
    }
  }
}

function Get-MetricValue($Point) {
  $value = 0.0
  if ($null -eq $Point.value -or $Point.value.Count -ne 2 -or
      -not [double]::TryParse([string]$Point.value[1],[Globalization.NumberStyles]::Float,[Globalization.CultureInfo]::InvariantCulture,[ref]$value) -or
      [double]::IsNaN($value) -or [double]::IsInfinity($value) -or $value -lt 0) {
    throw 'Missing or invalid Prometheus sample value'
  }
  return $value
}

function Assert-EnduranceResources($Sample) {
  if ($Sample.Prometheus.status -ne 'success' -or $Sample.ScrapeTimestamps.status -ne 'success') {
    throw 'Resource sampling failed'
  }
  $sampleUnix = ([DateTimeOffset]$Sample.AtUTC).ToUnixTimeSeconds()
  foreach ($instance in @('receiver:9090','indexer:9090','indexer-audit:9090')) {
    foreach ($name in @('go_memstats_heap_alloc_bytes','go_goroutines')) {
      $point = @($Sample.Prometheus.data.result | Where-Object { $_.metric.instance -eq $instance -and $_.metric.__name__ -eq $name })
      $stamp = @($Sample.ScrapeTimestamps.data.result | Where-Object { $_.metric.instance -eq $instance -and $_.metric.sample_metric -eq $name })
      if ($point.Count -ne 1 -or $stamp.Count -ne 1) { throw "Missing required $name for $instance" }
      $age = $sampleUnix - (Get-MetricValue $stamp[0])
      if ($age -lt -10 -or $age -gt 45) { throw "Stale $name for $instance" }
      $limit = if ($name -eq 'go_goroutines') { 512 } else { 512MB }
      if ((Get-MetricValue $point[0]) -gt $limit) { throw "$name exceeded its ceiling for $instance" }
    }
  }
}

function Test-ExpectedCanaryInterruption([DateTimeOffset]$Start,[DateTimeOffset]$End,[object[]]$Faults) {
  foreach ($fault in $Faults) {
    # Search has a five-second ES refresh interval and a retry window after a pause.
    if ($Start -le ([DateTimeOffset]$fault.RestoredUTC).AddSeconds(30) -and $End -ge [DateTimeOffset]$fault.PausedUTC) { return $true }
  }
  return $false
}

function Assert-WorkloadSamples([object[]]$Samples,[DateTimeOffset]$Start,[int]$Seconds,[object[]]$Faults,[bool]$CheckResources) {
  if ($Samples.Count -eq 0) { throw 'Missing workload samples' }
  $last = $Start
  $ordinary = 0
  foreach ($sample in $Samples) {
    $at = [DateTimeOffset]$sample.AtUTC
    if ($at -lt $last -or ($at-$last).TotalSeconds -gt 45) { throw 'Gap in workload sampling' }
    $last = $at
    if ($CheckResources) { Assert-EnduranceResources $sample }
    if (-not $sample.CanaryStartedUTC -or -not $sample.CanaryFinishedUTC -or $null -eq $sample.Canary -or $null -eq $sample.CanaryExit) {
      throw 'Missing search canary result'
    }
    if (-not (Test-ExpectedCanaryInterruption ([DateTimeOffset]$sample.CanaryStartedUTC) ([DateTimeOffset]$sample.CanaryFinishedUTC) $Faults)) {
      $ordinary++
      if ($sample.CanaryExit -ne 0 -or -not $sample.Canary.Success -or $sample.Canary.Seconds -ge 10) {
        throw 'Ordinary search canary failed or exceeded ten seconds'
      }
    }
  }
  if (($Start.AddSeconds($Seconds)-$last).TotalSeconds -gt 45 -or $ordinary -eq 0) {
    throw 'Incomplete workload sampling coverage'
  }
  foreach ($fault in $Faults) {
    $after = ([DateTimeOffset]$fault.RestoredUTC).AddSeconds(30)
    if (-not @($Samples | Where-Object { ([DateTimeOffset]$_.CanaryStartedUTC) -ge $after -and ([DateTimeOffset]$_.CanaryStartedUTC) -le $after.AddSeconds(45) -and $_.Canary.Success -and $_.Canary.Seconds -lt 10 }).Count) {
      throw 'No successful canary in the post-fault verification window'
    }
  }
}
