param(
  [Parameter(Mandatory=$true)][string]$RunDirectory,
  [int]$MicroSeconds=2,
  [int]$MicroCount=10,
  [ValidateRange(1024,65535)][int]$PostgresPort=15432,
  [ValidateSet(15,360)][int]$EnduranceMinutes=360,
  [string]$ReuseComponentRun,
  [string]$ReuseBeforeEnduranceRun,
  [switch]$OrdinaryOnly,
  [switch]$ValidateRunner
)
$ErrorActionPreference='Stop'
. (Join-Path $PSScriptRoot 'benchmark-evidence.ps1')
$inventory=Get-Content (Join-Path $PSScriptRoot 'benchmark-inventory.json') -Raw | ConvertFrom-Json
Set-Location (Split-Path $PSScriptRoot -Parent)
$workspace=$PWD.Path
$runPath=[IO.Path]::GetFullPath($RunDirectory)
$artifactRoot=[IO.Path]::GetFullPath((Join-Path $workspace 'artifacts/benchmarks'))+[IO.Path]::DirectorySeparatorChar
if(-not $runPath.StartsWith($artifactRoot,[StringComparison]::OrdinalIgnoreCase)){throw 'Run directory must be inside artifacts/benchmarks'}
New-Item -ItemType Directory -Force -Path $runPath | Out-Null
if(Test-Path (Join-Path $runPath 'status.json')){throw 'Use a new run directory; existing benchmark evidence must not be overwritten'}
if($ReuseComponentRun -and $ValidateRunner){throw 'Component evidence can only be reused in a full run'}
if($ReuseBeforeEnduranceRun -and ($ReuseComponentRun -or $ValidateRunner)){throw 'Endurance continuation requires one earlier workload run'}
if($OrdinaryOnly -and ($ReuseComponentRun -or $ReuseBeforeEnduranceRun -or $ValidateRunner)){throw 'An ordinary-only run uses fresh evidence'}
$env:GOCACHE=Join-Path $workspace '.cache/build'
$env:GOMODCACHE=Join-Path $workspace '.cache/mod'
$env:GOMAXPROCS='16'
$env:APEX_AGENT_TOKEN='benchmark-demo-credential-32-bytes'
$env:AGENTS_JSON='[{"token":"benchmark-demo-credential-32-bytes","site":"demo"},{"token":"benchmark-rotated-credential-32-bytes","site":"demo"},{"token":"benchmark-noisy-credential-32-bytes","site":"noisy"},{"token":"benchmark-protected-credential-32-bytes","site":"protected"}]'
$env:APP_IMAGE='apexanalytic:benchmark-current'
$env:APEX_BENCHMARK_FIXTURE='owned-local'
$env:APEX_FIXTURE_POSTGRES_PORT=[string]$PostgresPort
$env:RECEIVER_URL='http://localhost:8080'
$env:ES_URL='http://localhost:9200'
$goExe=(Get-Command go).Source
$dockerExe=(Get-Command docker).Source
$children=New-Object Collections.Generic.List[Diagnostics.Process]
$results=New-Object Collections.Generic.List[object]
$initialC=[IO.DriveInfo]::new('C:/').AvailableFreeSpace
$initialD=[IO.DriveInfo]::new('D:/').AvailableFreeSpace
$fixturesStarted=$false
$quorumStarted=$false
$keepAwake=$false
$stageName='prepare'
$stopPath=Join-Path $runPath 'STOP'

function Save-State([string]$Status){
  $snapshot=@{Status=$Status;Stage=$script:stageName;RunnerPID=$PID;ActiveChildPIDs=@($script:children.ToArray()|ForEach-Object{$_.Id});UpdatedUTC=[DateTime]::UtcNow.ToString('o');Results=@($script:results.ToArray());StopFile=$script:stopPath}
  Write-BenchmarkStatus (Join-Path $script:runPath 'status.json') ($snapshot | ConvertTo-Json -Depth 10)
}
function Guard-Budget {
  if(Test-Path -LiteralPath $script:stopPath){throw 'Stop requested through run STOP file'}
  $cfree=[IO.DriveInfo]::new('C:/').AvailableFreeSpace
  $dfree=[IO.DriveInfo]::new('D:/').AvailableFreeSpace
  if($cfree -lt 40GB -or $dfree -lt 60GB -or ($script:initialC-$cfree) -gt 30GB -or ($script:initialD-$dfree) -gt 25GB){throw 'Benchmark disk budget reached; evidence retained, workload stopped'}
}
function Rotate-Credential([string]$Path,[string]$Value){
 $temp=$Path+'.next'
 [IO.File]::WriteAllText($temp,$Value,[Text.UTF8Encoding]::new($false))
 if(Test-Path -LiteralPath $Path){
  $replaced=$false
  for($attempt=0;$attempt -lt 20;$attempt++){
   try{[IO.File]::Replace($temp,$Path,($Path+'.previous'));$replaced=$true;break}catch [IO.IOException]{Start-Sleep -Milliseconds 10}
  }
  if(-not $replaced){throw 'Credential replacement could not acquire its bounded file-sharing window'}
 }else{[IO.File]::Move($temp,$Path)}
}
function Start-Owned([string]$Name,[string]$Program,[string[]]$Arguments){
  $stdout=Join-Path $script:runPath ($Name+'.stdout.log');$stderr=Join-Path $script:runPath ($Name+'.stderr.log')
  $settings=@{FilePath=$Program;WorkingDirectory=$script:workspace;WindowStyle='Hidden';RedirectStandardOutput=$stdout;RedirectStandardError=$stderr;PassThru=$true}
  if($Arguments.Count -gt 0){$settings.ArgumentList=$Arguments}
  $process=Start-Process @settings
  [void]$process.Handle
  $script:children.Add($process)
  return $process
}
function Wait-Owned($Process,[int]$TimeoutSeconds,[scriptblock]$During=$null,[switch]$Cleanup){
  $until=[DateTime]::UtcNow.AddSeconds($TimeoutSeconds)
  while(-not $Process.WaitForExit(1000)){
    if(-not $Cleanup){Guard-Budget}
    if([DateTime]::UtcNow -gt $until){throw "Owned process exceeded ${TimeoutSeconds}s deadline"}
    if($During){& $During}
    Save-State 'running'
  }
  $Process.WaitForExit();$Process.Refresh()
  $code=$Process.ExitCode
  [void]$script:children.Remove($Process)
  $Process.Dispose()
  return $code
}
function Run-Step([string]$Name,[string]$Program,[string[]]$Arguments,[int]$Timeout=600,[string]$InventoryKey='',[switch]$Cleanup){
  $script:stageName=$Name
  Save-State 'running';$at=[DateTime]::UtcNow
  $p=Start-Owned $Name $Program $Arguments
  $exit=Wait-Owned $p $Timeout -Cleanup:$Cleanup
  $result=@{Name=$Name;StartedUTC=$at.ToString('o');FinishedUTC=[DateTime]::UtcNow.ToString('o');ExitCode=$exit;Status='passed';Command=@($Program)+$Arguments}
  if($exit -ne 0){$result.Status='failed'}
  if($InventoryKey -ne ''){
    $counts=@(Get-BenchmarkCounts (Get-Content (Join-Path $script:runPath ($Name+'.stdout.log'))))
    $expectedCount=1
    $cpu=16
    foreach($argument in $Arguments){
      if($argument -match '^-test.count=(\d+)$'){$expectedCount=[int]$Matches[1]}
      if($argument -match '^-test.cpu=(\d+)$'){$cpu=[int]$Matches[1]}
    }
    ConvertTo-Json -InputObject $counts|Set-Content -Encoding utf8 (Join-Path $script:runPath ($Name+'.sample-counts.json'))
    try { Assert-BenchmarkInventory $counts $script:inventory.$InventoryKey $cpu $expectedCount }
    catch { $result.Status='failed-benchmark-inventory';$result.Error=$_.Exception.Message }
  }
  $script:results.Add($result);Save-State 'running'
  if($result.Status -ne 'passed'){throw "Stage $Name failed; see preserved logs"}
}
function Start-Sample([string]$Name){
  $at=[DateTime]::UtcNow
  $tag="$Name-sample-$($at.Ticks)"
  $sampler=Join-Path $PSScriptRoot 'sample-benchmark.ps1'
  $probe=Join-Path $script:runPath 'benchprobe.exe'
  $child=Start-Owned $tag (Get-Process -Id $PID).Path @('-NoProfile','-ExecutionPolicy','Bypass','-File',('"{0}"' -f $sampler),'-Name',$Name,'-Probe',('"{0}"' -f $probe),'-Docker',('"{0}"' -f $script:dockerExe))
  return @{Process=$child;Tag=$tag;At=$at}
}
function Finish-Sample([string]$Name,$Sample){
  $exit=Wait-Owned $Sample.Process 45
  $rawPath=Join-Path $script:runPath ($Sample.Tag+'.stdout.log')
  if($exit -ne 0 -or (Get-Item $rawPath).Length -eq 0){throw "Sample process failed for $Name"}
  Get-Content $rawPath | Add-Content -Encoding utf8 (Join-Path $script:runPath ($Name+'.samples.ndjson'))
}
function Load-Arguments([string]$Name,[int]$Rate,[string]$Duration,[int]$Batch=32,[int]$Workers=2,[string[]]$Extra=@()){
 return @('-rate',"$Rate",'-duration',$Duration,'-batch',"$Batch",'-workers',"$Workers",'-ledger',(Join-Path $script:runPath ($Name+'.accepted.ndjson')),'-report',(Join-Path $script:runPath ($Name+'.report.json')),'-recovery-timeout','30m')+$Extra
}
function Assert-Load([string]$Name,[int]$Target,[bool]$Ordinary,[DateTimeOffset]$Started=[DateTimeOffset]::UtcNow,[int]$Seconds=0,[object[]]$Faults=@()){
 $r=Get-Content (Join-Path $script:runPath ($Name+'.report.json')) | ConvertFrom-Json
 $valid=$r.Accepted -gt 0 -and $r.Offered -eq ($r.Attempted+$r.GeneratorDropped) -and $r.Attempted -eq ($r.Accepted+$r.DefinitelyRejected+$r.Uncertain) -and $r.Reconciliation.Expected -eq $r.Accepted -and $r.Reconciliation.Indexed -eq $r.Accepted -and $r.Reconciliation.Corrupt -eq 0 -and $r.Reconciliation.Pending -eq 0
 $policy=$valid
 $sampleError=$null
 if($Ordinary){$policy=$policy -and $r.OfferedEPS -ge 0.95*$Target -and $r.P99Millis -lt 2000 -and ($r.Rejected+$r.GeneratorDropped) -le 0.001*$r.Offered
  $samplesPath=Join-Path $script:runPath ($Name+'.samples.ndjson')
   if($Seconds -gt 0){
    try{
     $samples=@(Get-Content $samplesPath|ForEach-Object{$_|ConvertFrom-Json})
     Assert-WorkloadSamples $samples $Started $Seconds $Faults ($Name -in @('BEN29','BEN29-short'))
    }catch{$policy=$false;$sampleError=$_.Exception.Message}
  }
 }
 $result=@{Name=$Name+'-policy';Status='passed';ActualOfferedEPS=$r.OfferedEPS;TargetEPS=$Target;SchedulerDeficitEPS=$Target-$r.OfferedEPS;Ordinary=$Ordinary;FullReconciliation=$valid;SampleError=$sampleError}
 if(-not $policy){$result.Status='failed-policy'}
 $script:results.Add($result);Save-State 'running'
 if(-not $policy){throw "Workload policy failed for $Name; later acceptance/endurance stages must not claim success"}
}
function Run-Load([string]$Name,[int]$Rate,[string]$Duration,[int]$Seconds,[bool]$Ordinary=$false,[string[]]$Extra=@(),[scriptblock]$Disturbance=$null){
 $script:stageName=$Name;Save-State 'running';$at=[DateTime]::UtcNow;$p=Start-Owned $Name (Join-Path $script:runPath 'loadtest.exe') (Load-Arguments $Name $Rate $Duration 32 2 $Extra)
 $sampling=@{Current=$null;Next=$at}
 $script:faultWindows=@()
 $exit=Wait-Owned $p ($Seconds+1900) {
  if($Disturbance){& $Disturbance $at;$script:stageName=$Name}
  if($sampling.Current -and $sampling.Current.Process.HasExited){Finish-Sample $Name $sampling.Current;$sampling.Current=$null}
  if($sampling.Current -and ([DateTime]::UtcNow-$sampling.Current.At).TotalSeconds -gt 45){throw "Sample process timed out for $Name"}
  if(-not $sampling.Current -and [DateTime]::UtcNow -ge $sampling.Next -and [DateTime]::UtcNow -lt $at.AddSeconds($Seconds)){
   $sampling.Current=Start-Sample $Name
   $sampling.Next=$sampling.Current.At.AddSeconds(15)
  }
 }
 if($sampling.Current){Finish-Sample $Name $sampling.Current}
 $script:results.Add(@{Name=$Name;Status=$(if($exit -eq 0){'passed'}else{'failed'});ExitCode=$exit;StartedUTC=$at.ToString('o');FinishedUTC=[DateTime]::UtcNow.ToString('o')});Save-State 'running'
 if($exit -ne 0){throw "Workload $Name failed"}
 if($Name -in @('BEN29','BEN29-short') -and $script:faultWindows.Count -ne 3){throw 'Endurance did not record all three ES disturbances'}
 Assert-Load $Name $Rate $Ordinary $at $Seconds $script:faultWindows
}

function Start-ESFault([string]$Name,[int]$Number){
 $script:esFault=@{Number=$Number;PausedUTC=$null;RestoredUTC=$null}
 Run-Step "$Name-pause-$Number" $script:dockerExe @('compose','pause','elasticsearch') 30
 $script:esFault.PausedUTC=[DateTimeOffset]::UtcNow.ToString('o')
}

function Restore-ESFault([string]$Name,[switch]$Cleanup){
 if(-not $script:esFault){return}
 Run-Step "$Name-unpause-$($script:esFault.Number)" $script:dockerExe @('compose','unpause','elasticsearch') 30 -Cleanup:$Cleanup
 $script:esFault.RestoredUTC=[DateTimeOffset]::UtcNow.ToString('o')
 if($script:esFault.PausedUTC){
  $script:faultWindows+=@($script:esFault)
  $script:esFault | ConvertTo-Json -Compress | Add-Content -Encoding utf8 (Join-Path $runPath "$Name.fault-windows.ndjson")
 }
 $script:esFault=$null
}
function Start-Fixtures {
 $projects = @('apexanalytic')
 if (-not $OrdinaryOnly) { $projects += 'apexanalytic-ha' }
 foreach($project in $projects){
  $ids=@(& $script:dockerExe ps -aq --filter "label=com.docker.compose.project=$project")
  if($LASTEXITCODE -ne 0){throw "Cannot enumerate local fixtures for $project"}
  if($ids.Count -eq 0){continue}
  $resources=& $script:dockerExe inspect $ids | ConvertFrom-Json
  if($LASTEXITCODE -ne 0){throw "Cannot inspect local fixtures for $project"}
  foreach($resource in $resources){
   $directory=$resource.Config.Labels.'com.docker.compose.project.working_dir'
   if(-not $directory -or [IO.Path]::GetFullPath($directory) -ne $script:workspace){
    throw "Fixture ownership not established for $($resource.Name)"
   }
  }
 }
 $script:fixturesStarted=$true
 Run-Step 'start-fixtures' $script:dockerExe @('compose','--profile','testing','--profile','agent','--profile','monitoring','up','-d','--wait','--wait-timeout','180','receiver','indexer','indexer-audit','postgres','vector','prometheus','alertmanager','ops','kafka-exporter','es-exporter','node-exporter') 240
 if (-not $OrdinaryOnly) {
  $script:quorumStarted = $true
  Run-Step 'start-quorum' $script:dockerExe @('compose','-f','compose.ha.yaml','up','-d','--wait','--wait-timeout','180') 240
 }
}

function Reuse-ComponentResults([string]$PriorDirectory){
 $prior=[IO.Path]::GetFullPath($PriorDirectory)
 if(-not $prior.StartsWith($artifactRoot,[StringComparison]::OrdinalIgnoreCase) -or $prior -eq $runPath){
  throw 'Select an earlier run inside artifacts/benchmarks'
 }
 $config=Get-Content (Join-Path $prior 'manifest.json') -Raw | ConvertFrom-Json
 $status=Get-Content (Join-Path $prior 'status.json') -Raw | ConvertFrom-Json
 $previousGo=[IO.File]::ReadAllText((Join-Path $prior 'go-version.txt')).Trim()
 $currentGo=[IO.File]::ReadAllText((Join-Path $runPath 'go-version.txt')).Trim()
 if($config.MicroSeconds -ne $MicroSeconds -or $config.MicroCount -ne $MicroCount -or
    $config.GOMAXPROCS -ne 16 -or $config.Corpus -ne 'synthetic-v1-seed-7112026' -or $previousGo -ne $currentGo){
  throw 'Earlier component run used different measurement settings or toolchain'
 }
 foreach($binary in @('event.test.exe','components.test.exe','source.test.exe')){
  $previousHash=(Get-FileHash -LiteralPath (Join-Path $prior $binary) -Algorithm SHA256).Hash
  $currentHash=(Get-FileHash -LiteralPath (Join-Path $runPath $binary) -Algorithm SHA256).Hash
  if($previousHash -ne $currentHash){throw "Component binary differs from earlier run: $binary"}
 }
 $stages=[ordered]@{'legacy-parse'=$MicroCount;'BEN-components'=$MicroCount;'BEN05-06'=$MicroCount;'BEN07'=10;'BEN08'=10;'CPU-profile'=1}
 foreach($name in $stages.Keys){
  $stage=$status.Results|Where-Object{$_.Name -eq $name}
  if($stage.Status -ne 'passed' -or $stage.ExitCode -ne 0){throw "Earlier run did not pass $name"}
  $counts=@(Get-BenchmarkCounts (Get-Content (Join-Path $prior "$name.stdout.log")))
  Assert-BenchmarkInventory $counts $inventory.$name 16 $stages[$name]
  $results.Add(@{Name=$name;Status='passed';ExitCode=0;ReusedFrom=$prior;StartedUTC=$stage.StartedUTC;FinishedUTC=$stage.FinishedUTC})
 }
 $profile=$status.Results|Where-Object{$_.Name -eq 'CPU-profile-top'}
 if($profile.Status -ne 'passed' -or $profile.ExitCode -ne 0 -or
    -not (Test-Path (Join-Path $prior 'cpu.prof') -PathType Leaf) -or
    -not (Test-Path (Join-Path $prior 'memory.prof') -PathType Leaf)){
  throw 'Earlier run did not preserve its profile evidence'
 }
 $results.Add(@{Name='CPU-profile-top';Status='passed';ExitCode=0;ReusedFrom=$prior})
 Save-State 'running'
}

function Reuse-WorkloadResults([string]$PriorDirectory){
 $prior=[IO.Path]::GetFullPath($PriorDirectory)
 if(-not $prior.StartsWith($artifactRoot,[StringComparison]::OrdinalIgnoreCase) -or $prior -eq $runPath){
  throw 'Select an earlier workload run inside artifacts/benchmarks'
 }
 $priorManifest=Get-Content (Join-Path $prior 'manifest.json') -Raw|ConvertFrom-Json
 $status=Get-Content (Join-Path $prior 'status.json') -Raw|ConvertFrom-Json
 $cleanup=Get-Content (Join-Path $prior 'cleanup.json') -Raw|ConvertFrom-Json
 if($status.Status -notin @('failed','complete') -or $cleanup.MainExit -ne 0 -or $cleanup.HAExit -ne 0){
  throw 'Earlier workload run must finish fixture cleanup before endurance resumes'
 }
 if($priorManifest.PostgresPort -ne $PostgresPort -or $priorManifest.Corpus -ne 'synthetic-v1-seed-7112026'){
  throw 'Endurance continuation requires the same fixture port and corpus'
 }
 $required=@(
  'correctness','legacy-parse','BEN-components','BEN05-06','BEN07','BEN08','CPU-profile','CPU-profile-top','BEN23',
  'BEN16-18-20','BEN19-apply','BEN21','BEN22','warmup-policy','BEN24-policy',
  'BEN25-step-500-policy','BEN25-step-1500-policy','BEN25-step-3000-policy','BEN25-step-6000-policy','BEN25-burst-policy','BEN25-recovery-policy',
  'BEN26-noisy-policy','BEN26-protected-policy','BEN26-demo-policy','BEN26-demo-rotated-policy',
  'BEN27-policy','BEN27-pause-1','BEN27-unpause-1','BEN28-rollback','BEN28-rollforward','BEN28-workers','BEN28-policy','BEN30-plain-policy','BEN30-realistic-policy'
 )
 foreach($name in $required){
  $stage=@($status.Results|Where-Object{$_.Name -eq $name -and $_.Status -eq 'passed'})
  if($stage.Count -ne 1){throw "Earlier run did not pass $name"}
  if($name.EndsWith('-policy') -and -not $stage[0].FullReconciliation){throw "Earlier run did not reconcile $name"}
  $result=@{Name=$name;Status='passed';ReusedFrom=$prior}
  if($stage[0].ReusedFrom){$result.ReusedFrom=$stage[0].ReusedFrom}
  $results.Add($result)
 }
 foreach($file in @('loadtest.exe','benchprobe.exe','image-manifest.json')){
  Copy-Item -LiteralPath (Join-Path $prior $file) -Destination (Join-Path $runPath $file)
 }
 $image=Get-Content (Join-Path $runPath 'image-manifest.json') -Raw|ConvertFrom-Json
 $actual=& $script:dockerExe image inspect $image.ImageID --format '{{.Id}}'
 if($LASTEXITCODE -ne 0 -or $actual -ne $image.ImageID){throw 'Earlier workload image is unavailable'}
 $env:APP_IMAGE=$image.ImageID
 Save-State 'running'
}

try {
  if(-not $ValidateRunner){
   Add-Type -TypeDefinition @'
using System.Runtime.InteropServices;
public static class BenchmarkPowerRequest {
    [DllImport("kernel32.dll")]
    public static extern uint SetThreadExecutionState(uint flags);
}
'@
   $keepAwake=[BenchmarkPowerRequest]::SetThreadExecutionState(2147483649) -ne 0
   if(-not $keepAwake){throw 'Cannot keep the system awake for the benchmark duration'}
  }
 {
  @{StartedUTC=[DateTime]::UtcNow.ToString('o');Corpus='synthetic-v1-seed-7112026';GOMAXPROCS=16;MicroSeconds=$MicroSeconds;MicroCount=$MicroCount;PostgresPort=$PostgresPort;ReusedComponentRun=$ReuseComponentRun;ReusedWorkloadRun=$ReuseBeforeEnduranceRun;Baseline='1000 events/s for 30m';Endurance="100 events/s for ${EnduranceMinutes}m";Policy=@{OfferedTargetFraction=0.95;MaxRejectedAndDroppedFraction=0.001;AcceptanceP99Milliseconds=2000;SearchCanarySeconds=10};Budgets=@{MinCFreeBytes=40GB;MinDFreeBytes=60GB;MaxCGrowthBytes=30GB;MaxDGrowthBytes=25GB};Scope='Windows/Docker Desktop; same-host RF1/RF3; no independent failure-domain claim'} | ConvertTo-Json -Depth 8 | Set-Content -Encoding utf8 (Join-Path $runPath 'manifest.json')
  Get-ChildItem cmd,internal,pkg,integration,scripts,deploy -Recurse -File | Get-FileHash -Algorithm SHA256 | Select-Object Path,Hash | ConvertTo-Json | Set-Content -Encoding utf8 (Join-Path $runPath 'source-hashes.json')
  & $goExe version | Set-Content (Join-Path $runPath 'go-version.txt')
 }.Invoke()
 Guard-Budget
 if($ReuseBeforeEnduranceRun){
  Reuse-WorkloadResults $ReuseBeforeEnduranceRun
  Start-Fixtures
  Run-Load 'endurance-warmup' 1000 '30s' 30 $true
 }else{
 Run-Step 'correctness' $goExe @('test','./...','-count=1') 300
 if(-not $OrdinaryOnly){
 Run-Step 'compile-components' $goExe @('test','-c','./internal/benchmarks','-o',(Join-Path $runPath 'components.test.exe')) 120
  Run-Step 'compile-event' $goExe @('test','-c','./internal/event','-o',(Join-Path $runPath 'event.test.exe')) 120
 Run-Step 'compile-source' $goExe @('test','-c','-tags','benchmarkstorage','./pkg/source','-o',(Join-Path $runPath 'source.test.exe')) 120
 Run-Step 'compile-generator' $goExe @('test','-c','-tags','benchmarkstorage','./cmd/loadtest','-o',(Join-Path $runPath 'generator.test.exe')) 120
 Run-Step 'compile-dependencies' $goExe @('test','-c','-tags','benchmarkintegration','./integration','-o',(Join-Path $runPath 'dependencies.test.exe')) 120
 }
 foreach($tool in @('loadtest','benchprobe','deploy','storage')){Run-Step ('compile-'+$tool) $goExe @('build','-o',(Join-Path $runPath ($tool+'.exe')),('./cmd/'+$tool)) 120}
 Run-Step 'build-image' (Join-Path $runPath 'deploy.exe') @('-build-only','-image',$env:APP_IMAGE,'-manifest',(Join-Path $runPath 'image-manifest.json')) 600
 $imageManifest=Get-Content (Join-Path $runPath 'image-manifest.json')|ConvertFrom-Json
 $env:APP_IMAGE=$imageManifest.ImageID
 if($OrdinaryOnly){
  Start-Fixtures
  Run-Load 'warmup' 1000 '30s' 30 $false
  Run-Load 'BEN24' 1000 '30m' 1800 $true
  Save-State 'ordinary-passed'
  return
 }
 if($ValidateRunner){
   Run-Step 'runner-component-preflight' (Join-Path $runPath 'components.test.exe') @('-test.run=^$','-test.bench=^BenchmarkBEN','-test.benchtime=1x','-test.count=1','-test.benchmem') 120 'BEN-components'
   Run-Step 'runner-source-preflight' (Join-Path $runPath 'source.test.exe') @('-test.run=^$','-test.bench=^BenchmarkBEN0[56]','-test.benchtime=1x','-test.count=1') 120 'BEN05-06'
   Run-Step 'runner-logger-preflight' (Join-Path $runPath 'source.test.exe') @('-test.run=^$','-test.bench=^BenchmarkBEN07','-test.benchtime=1x','-test.count=1') 120 'BEN07'
   Run-Step 'runner-frontend-preflight' (Join-Path $runPath 'source.test.exe') @('-test.run=^$','-test.bench=^BenchmarkBEN08','-test.benchtime=1x','-test.count=1') 120 'BEN08'
   Run-Step 'runner-generator-preflight' (Join-Path $runPath 'generator.test.exe') @('-test.run=^$','-test.bench=^BenchmarkBEN23','-test.benchtime=1x','-test.count=1','-test.timeout=5m') 300 'BEN23'
  Start-Fixtures
   Run-Step 'runner-dependency-preflight' (Join-Path $runPath 'dependencies.test.exe') @('-test.run=^$','-test.bench=^BenchmarkBEN(16|17|18|20)','-test.benchtime=1x','-test.count=1','-test.timeout=5m') 330 'BEN16-18-20'
   foreach($case in @(19,21,22)){
    $key=if($case -eq 19){'BEN19-apply'}else{'BEN'+$case}
    Run-Step ('preflight-'+$key) (Join-Path $runPath 'dependencies.test.exe') @('-test.run=^$',('-test.bench=^BenchmarkBEN'+$case),'-test.benchtime=1x','-test.count=1','-test.v','-test.timeout=5m') 330 $key
   }
  $tokenPath=Join-Path $runPath 'overlap-credential.txt';Rotate-Credential $tokenPath 'benchmark-demo-credential-32-bytes';$script:rotationChecked=$false
  Run-Load 'runner-smoke' 1000 '5s' 5 $true @('-token-file',$tokenPath) {param($at);if(-not $script:rotationChecked){Rotate-Credential $tokenPath 'benchmark-rotated-credential-32-bytes';$script:rotationChecked=$true}}
   Assert-EnduranceResources (Get-Content (Join-Path $runPath 'runner-smoke.samples.ndjson') -Tail 1 | ConvertFrom-Json)
  Save-State 'preflight-passed'
  return
 }
 # Compile and image preparation are complete before authoritative CPU samples.
 if($ReuseComponentRun){
  Reuse-ComponentResults $ReuseComponentRun
 }else{
  Run-Step 'legacy-parse' (Join-Path $runPath 'event.test.exe') @('-test.run=^$','-test.bench=^BenchmarkParse$',"-test.benchtime=$($MicroSeconds)s","-test.count=$MicroCount",'-test.benchmem','-test.cpu=16') 180 'legacy-parse'
  Run-Step 'BEN-components' (Join-Path $runPath 'components.test.exe') @('-test.run=^$','-test.bench=^BenchmarkBEN',"-test.benchtime=$($MicroSeconds)s","-test.count=$MicroCount",'-test.benchmem','-test.cpu=16','-test.timeout=3h') 10500 'BEN-components'
  Run-Step 'BEN05-06' (Join-Path $runPath 'source.test.exe') @('-test.run=^$','-test.bench=^BenchmarkBEN0[56]',"-test.benchtime=$($MicroSeconds)s","-test.count=$MicroCount",'-test.benchmem','-test.cpu=16') 1800 'BEN05-06'
  Run-Step 'BEN07' (Join-Path $runPath 'source.test.exe') @('-test.run=^$','-test.bench=^BenchmarkBEN07','-test.benchtime=100x','-test.count=10','-test.benchmem') 300 'BEN07'
  Run-Step 'BEN08' (Join-Path $runPath 'source.test.exe') @('-test.run=^$','-test.bench=^BenchmarkBEN08','-test.benchtime=10x','-test.count=10','-test.benchmem') 300 'BEN08'
  Run-Step 'CPU-profile' (Join-Path $runPath 'components.test.exe') @('-test.run=^$','-test.bench=^BenchmarkBEN01Parse$/^application$/^bytes=32768$','-test.benchtime=10s','-test.count=1',('-test.cpuprofile='+(Join-Path $runPath 'cpu.prof')),('-test.memprofile='+(Join-Path $runPath 'memory.prof'))) 60 'CPU-profile'
 Run-Step 'CPU-profile-top' $goExe @('tool','pprof','-top',(Join-Path $runPath 'components.test.exe'),(Join-Path $runPath 'cpu.prof')) 60
 }
 Run-Step 'BEN23' (Join-Path $runPath 'generator.test.exe') @('-test.run=^$','-test.bench=^BenchmarkBEN23','-test.benchtime=1x','-test.count=1','-test.timeout=5m') 300 'BEN23'
 Start-Fixtures
  Run-Step 'BEN16-18-20' (Join-Path $runPath 'dependencies.test.exe') @('-test.run=^$','-test.bench=^BenchmarkBEN(16|17|18|20)','-test.benchtime=10x','-test.count=10','-test.benchmem','-test.timeout=1h') 3700 'BEN16-18-20'
  Run-Step 'BEN19-apply' (Join-Path $runPath 'dependencies.test.exe') @('-test.run=^$','-test.bench=^BenchmarkBEN19','-test.benchtime=1x','-test.count=3','-test.benchmem','-test.timeout=15m') 1000 'BEN19-apply'
  foreach($case in @(21,22)){Run-Step ('BEN'+$case) (Join-Path $runPath 'dependencies.test.exe') @('-test.run=^$',('-test.bench=^BenchmarkBEN'+$case),'-test.benchtime=1x','-test.count=1','-test.v','-test.timeout=5m') 330 ('BEN'+$case)}
 Run-Load 'warmup' 1000 '30s' 30 $false
 Run-Load 'BEN24' 1000 '30m' 1800 $true
 foreach($rate in @(500,1500,3000,6000)){Run-Load ('BEN25-step-'+$rate) $rate '30s' 30 $false}
 Run-Step 'BEN25-burst' (Join-Path $runPath 'loadtest.exe') (Load-Arguments 'BEN25-burst' 20000 '10s' 128 8) 1900
 Assert-Load 'BEN25-burst' 20000 $false
 Run-Load 'BEN25-recovery' 1000 '30s' 30 $true
 # Independent senders share one explicitly recorded fairness window.
 $stageName='BEN26';$fair=@()
 foreach($spec in @(@('noisy',10000,'benchmark-noisy-credential-32-bytes','application'),@('protected',1000,'benchmark-protected-credential-32-bytes','application'),@('demo',100,'benchmark-demo-credential-32-bytes','audit'),@('demo-rotated',100,'benchmark-rotated-credential-32-bytes','application'))){
  $env:APEX_AGENT_TOKEN=$spec[2];$site=$spec[0];if($site -eq 'demo-rotated'){$site='demo'};$name='BEN26-'+$spec[0];$p=Start-Owned $name (Join-Path $runPath 'loadtest.exe') (Load-Arguments $name $spec[1] '30s' 32 2 @('-site',$site,'-log-type',$spec[3]));$fair+=@{Name=$name;Process=$p;Rate=$spec[1]}
 }
 $env:APEX_AGENT_TOKEN='benchmark-demo-credential-32-bytes'
 foreach($sender in $fair){if((Wait-Owned $sender.Process 1900) -ne 0){throw "Fairness sender $($sender.Name) failed"};Assert-Load $sender.Name $sender.Rate ($sender.Name -ne 'BEN26-noisy')}
 $script:esFault=$null
 try{
  Run-Load 'BEN27' 1000 '60s' 60 $false @() {
   param($at)
   $elapsed=([DateTime]::UtcNow-$at).TotalSeconds
   if(-not $script:esFault -and $script:faultWindows.Count -eq 0 -and $elapsed -ge 10){Start-ESFault 'BEN27' 1}
   if($script:esFault -and $elapsed -ge 30){Restore-ESFault 'BEN27'}
  }
  if($script:faultWindows.Count -ne 1){throw 'BEN27 did not complete its ES fault'}
 }finally{Restore-ESFault 'BEN27' -Cleanup}
 # Rollout candidates are immutable image IDs captured by the deployment tool.
 Run-Step 'BEN28-stage-old' (Join-Path $runPath 'deploy.exe') @('-image','apexanalytic:final-local') 240
 Run-Step 'BEN28-stage-current' (Join-Path $runPath 'deploy.exe') @('-image',$env:APP_IMAGE) 240
  Run-Step 'BEN28-stage-old-workers' (Join-Path $runPath 'deploy.exe') @('-workers','-image','apexanalytic:final-local') 240
 $script:rolloutDone=$false
  Run-Load 'BEN28' 1000 '60s' 60 $false @('-url','https://localhost:8443','-ca',(Join-Path $workspace '.cache/rollout/runtime/cert.pem')) {
   param($at)
   if($script:rolloutDone -or ([DateTime]::UtcNow-$at).TotalSeconds -lt 10){return}
   Run-Step 'BEN28-rollback' (Join-Path $runPath 'deploy.exe') @('-rollback') 240
   Run-Step 'BEN28-rollforward' (Join-Path $runPath 'deploy.exe') @('-image',$env:APP_IMAGE) 240
   if([DateTime]::UtcNow -ge $at.AddSeconds(60)){throw 'BEN28 worker replacement missed the offered traffic window'}
   Run-Step 'BEN28-workers' (Join-Path $runPath 'deploy.exe') @('-workers','-image',$env:APP_IMAGE) 240
   $script:rolloutDone=$true
  }
  if(-not $script:rolloutDone){throw 'BEN28 did not execute its planned rollout'}
 Run-Load 'BEN30-plain' 1000 '30s' 30 $true @('-gzip=false')
 Run-Load 'BEN30-realistic' 1000 '30s' 30 $true @('-workload','realistic')
 }
 # Endurance follows successful ordinary/fairness/correctness gates.
 $enduranceSeconds=$EnduranceMinutes*60
 $enduranceName=if($EnduranceMinutes -eq 15){'BEN29-short'}else{'BEN29'}
 $rotateSeconds=if($EnduranceMinutes -eq 15){180}else{3600}
 $faultSeconds=if($EnduranceMinutes -eq 15){@(60,300,600)}else{@(900,8100,15300)}
 $script:esFault=$null;$script:nextRotation=$rotateSeconds;$script:rotationNumber=0
 $tokenPath=Join-Path $runPath 'overlap-credential.txt';Rotate-Credential $tokenPath 'benchmark-demo-credential-32-bytes'
 try{
  Run-Load $enduranceName 100 "${EnduranceMinutes}m" $enduranceSeconds $true @('-token-file',$tokenPath) {
   param($at)
   $now=[DateTimeOffset]::UtcNow
   $elapsed=($now-[DateTimeOffset]$at).TotalSeconds
   if($script:esFault -and $now -ge ([DateTimeOffset]$script:esFault.PausedUTC).AddSeconds(5)){Restore-ESFault $enduranceName}
   $faultCount=$script:faultWindows.Count
   if(-not $script:esFault -and $faultCount -lt 3 -and $elapsed -ge $faultSeconds[$faultCount]){Start-ESFault $enduranceName ($faultCount+1)}
   if($elapsed -ge $script:nextRotation -and $elapsed -lt $enduranceSeconds){
    $script:rotationNumber++
    $credential=if($script:rotationNumber%2 -eq 1){'benchmark-rotated-credential-32-bytes'}else{'benchmark-demo-credential-32-bytes'}
    Rotate-Credential $tokenPath $credential
    $script:nextRotation+=$rotateSeconds
    @{AtUTC=$now.ToString('o');Milestone='overlap-credential-rotated';Rotation=$script:rotationNumber}|ConvertTo-Json -Compress|Add-Content (Join-Path $runPath "$enduranceName.milestones.ndjson")
   }
  }
 }finally{Restore-ESFault $enduranceName -Cleanup}
 Save-State 'complete'
}catch{
 @{AtUTC=[DateTime]::UtcNow.ToString('o');Stage=$stageName;Error=$_.Exception.Message} | ConvertTo-Json | Set-Content -Encoding utf8 (Join-Path $runPath 'failure.json')
 Save-State 'failed'
 throw
}finally{
  try{
   foreach($p in $children){try{if(-not $p.HasExited){& taskkill /PID $p.Id /T /F | Out-Null}}catch{}}
   if ($fixturesStarted) {
    $priorPreference = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
     & $dockerExe compose --profile testing --profile agent --profile monitoring stop *> (Join-Path $runPath 'cleanup-main.log')
     $mainExit = $LASTEXITCODE
     $haExit = 0
     if ($quorumStarted) {
      & $dockerExe compose -f compose.ha.yaml stop *> (Join-Path $runPath 'cleanup-ha.log')
      $haExit = $LASTEXITCODE
     }
     $owned = @(& $dockerExe ps -q --filter label=com.docker.compose.project=apexanalytic)
     if ($owned.Count -gt 0) { & $dockerExe stop $owned *> (Join-Path $runPath 'cleanup-rollout.log') }
     @{MainExit=$mainExit;HAExit=$haExit;QuorumStarted=$quorumStarted;RetainedVolumesPreserved=$true;AtUTC=[DateTime]::UtcNow.ToString('o')} |
      ConvertTo-Json | Set-Content (Join-Path $runPath 'cleanup.json')
    } finally {
     $ErrorActionPreference = $priorPreference
    }
   }
  }finally{if($keepAwake){[void][BenchmarkPowerRequest]::SetThreadExecutionState(2147483648)}}
}
