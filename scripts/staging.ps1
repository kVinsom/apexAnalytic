param(
  [Parameter(Mandatory=$true)][ValidateSet('Init','Reseed','Up','Scenario','Restore','Alert','Stop')][string]$Action,
  [string]$Runtime = '.cache/staging',
  [string]$Evidence,
  [string]$SourceEvidence,
  [uint64]$Seed = 18,
  [switch]$Browser,
  [switch]$Prebuilt
)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)

function Invoke-Checked([string]$Command, [string[]]$Arguments) {
    & $Command @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$Command failed with exit $LASTEXITCODE" }
}

if ($Action -eq 'Init') {
    Invoke-Checked go @('run','./cmd/mocksite','-mode','init','-runtime',$Runtime,'-seed',"$Seed")
    return
}

$environmentFile = Join-Path $Runtime 'staging.env'
if ($Action -eq 'Reseed') {
    $updated = foreach ($line in [IO.File]::ReadAllLines((Resolve-Path -LiteralPath $environmentFile).Path)) {
        if ($line.StartsWith('MOCK_SEED=')) { "MOCK_SEED=$Seed" }
        elseif ($line.StartsWith('MOCK_START=')) { "MOCK_START=$([DateTime]::UtcNow.ToString('o'))" }
        else { $line }
    }
    $absoluteEnvironment = (Resolve-Path -LiteralPath $environmentFile).Path
    $next = $absoluteEnvironment + '.next'
    [IO.File]::WriteAllLines($next, [string[]]$updated, [Text.UTF8Encoding]::new($false))
    [IO.File]::Replace($next, $absoluteEnvironment, $absoluteEnvironment + '.previous')
    return
}
$settings = @{}
foreach ($line in Get-Content -LiteralPath $environmentFile) {
    $pair = $line.Split('=', 2)
    if ($pair.Length -eq 2 -and $pair[0] -match '^[A-Z][A-Z0-9_]*$') { $settings[$pair[0]] = $pair[1] }
}
$compose = @('compose','--env-file',$environmentFile,'-f','compose.yaml','-f','compose.staging.yaml','--profile','testing','--profile','monitoring')
$settings.GetEnumerator() | ForEach-Object { [Environment]::SetEnvironmentVariable($_.Key, $_.Value, 'Process') }

function Setting([string]$Key, [string]$Fallback) {
    $value = [Environment]::GetEnvironmentVariable($Key, 'Process')
    if ($value) { return $value }
    return $Fallback
}

function Wait-VectorReceipt([string]$Status, [datetime]$After, [datetime]$StartsAt) {
    $deadline = [DateTime]::UtcNow.AddMinutes(2)
    while ([DateTime]::UtcNow -lt $deadline) {
        $records = & docker @compose exec -T ops tail -n 500 /data/alerts.ndjson
        if ($LASTEXITCODE -ne 0) { throw 'Could not read staging alert receipts' }
        foreach ($line in $records) {
            $receipt = $line | ConvertFrom-Json
            if ($receipt.status -eq $Status -and $receipt.alert -eq 'ApexVectorUnavailable' -and
                $receipt.labels.site -eq 'mock-primary' -and $receipt.labels.instance -eq 'vector-primary:9598' -and
                ([datetime]$receipt.received).ToUniversalTime() -ge $After -and
                ([datetime]$receipt.starts_at).ToUniversalTime() -ge $After -and
                ($StartsAt -eq [datetime]::MinValue -or ([datetime]$receipt.starts_at).ToUniversalTime() -eq $StartsAt)) {
                return $receipt
            }
        }
        Start-Sleep -Seconds 2
    }
    throw "No $Status receipt for the current primary Vector outage"
}

$tlsPort = Setting 'APEX_STAGE_TLS_PORT' '18443'
$esPort = Setting 'APEX_STAGE_ES_PORT' '19200'
$kibanaPort = Setting 'APEX_STAGE_KIBANA_PORT' '15601'
$kafkaPort = Setting 'APEX_STAGE_KAFKA_PORT' '29092'
$primaryPort = Setting 'APEX_STAGE_PRIMARY_PORT' '18081'
$protectedPort = Setting 'APEX_STAGE_PROTECTED_PORT' '18082'
$kibana = "http://localhost:$kibanaPort"

switch ($Action) {
    'Up' {
        $build = if ($Prebuilt) { '--no-build' } else { '--build' }
        Invoke-Checked docker ($compose + @('up',$build,'-d','receiver','indexer','indexer-audit','kibana',
            'nginx-primary','nginx-protected','vector-primary','vector-protected','prometheus','alertmanager',
            'ops','kafka-exporter','es-exporter','node-exporter'))
        $bootstrapped = $false
        for ($attempt = 0; $attempt -lt 90; $attempt++) {
            try {
                & (Join-Path $PSScriptRoot 'setup-kibana.ps1') -Url $kibana
                $bootstrapped = $true
                break
            } catch {
                Start-Sleep -Seconds 2
            }
        }
        if (-not $bootstrapped) { throw 'Kibana data view bootstrap timed out' }
    }
    'Scenario' {
        if (-not $Evidence) { throw 'Supply a fresh evidence directory with -Evidence' }
        $binaryName = if ([IO.Path]::DirectorySeparatorChar -eq '\') { 'mocksite.exe' } else { 'mocksite' }
        $binary = Join-Path (Resolve-Path -LiteralPath $Runtime).Path $binaryName
        Invoke-Checked go @('build','-o',$binary,'./cmd/mocksite')
        $common = @('-seed',$settings['MOCK_SEED'],'-evidence',$Evidence,'-ca',(Join-Path $Runtime 'tls/cert.pem'))
        $sourceArgs = @('-mode','sources','-primary',"http://localhost:$primaryPort",'-protected',"http://localhost:$protectedPort")
        if ($Browser) { $sourceArgs += '-browser' }
        Invoke-Checked $binary ($common + $sourceArgs)
        $claim = $compose + @('run','--rm','--no-deps','-T')
        $claimArgs = @('-mode','relay','-seed',$settings['MOCK_SEED'],'-timeout','90s')
        & docker @claim mock-primary @claimArgs -crash-after-send > (Join-Path $Evidence 'relay-crash.ndjson')
        if ($LASTEXITCODE -ne 75) { throw 'Primary relay did not reach the post-send crash boundary' }
        Invoke-Checked docker ($claim + @('mock-protected') + $claimArgs + @('-once')) |
            Set-Content -Encoding UTF8 (Join-Path $Evidence 'relay-protected.ndjson')
        Invoke-Checked docker ($claim + @('mock-primary') + $claimArgs + @('-once')) |
            Set-Content -Encoding UTF8 (Join-Path $Evidence 'relay-reclaimed.ndjson')
        $crash = Get-Content -Raw (Join-Path $Evidence 'relay-crash.ndjson') | ConvertFrom-Json
        $retry = Get-Content -Raw (Join-Path $Evidence 'relay-reclaimed.ndjson') | ConvertFrom-Json
        if ($crash.http -ne 204 -or $retry.http -ne 204 -or $crash.event_id -ne $retry.event_id) {
            throw 'Relay retry did not confirm the original audit identity'
        }
        Invoke-Checked $binary ($common + @('-mode','verify','-receiver',"https://localhost:$tlsPort",
            '-es',"http://localhost:$esPort",'-brokers',"localhost:$kafkaPort",'-kibana',$kibana))
    }
    'Restore' {
        if (-not $Evidence -or -not $SourceEvidence) { throw 'Restore requires -Evidence and -SourceEvidence' }
        $restorePort = Setting 'APEX_STAGE_RESTORE_PORT' '19201'
        $snapshot = 'apex-fixture-' + [Guid]::NewGuid().ToString('N')
        try {
            Invoke-Checked docker ($compose + @('--profile','restore','up','--wait','--wait-timeout','150','restore-target'))
            Invoke-Checked go @('run','./cmd/mocksite','-mode','restore','-seed',$settings['MOCK_SEED'],
                '-evidence',$Evidence,'-source-evidence',$SourceEvidence,'-es',"http://localhost:$esPort",
                '-destination',"http://localhost:$restorePort",'-snapshot',$snapshot,'-timeout','5m')
        } finally {
            Invoke-Checked docker ($compose + @('--profile','restore','stop','restore-target'))
        }
    }
    'Alert' {
        if (-not $Evidence) { throw 'Alert requires a fresh -Evidence directory and an unused seed/start pair' }
        $faultAt = [DateTime]::UtcNow
        $common = @('-seed',$settings['MOCK_SEED'],'-evidence',$Evidence,'-es',"http://localhost:$esPort")
        try {
            Invoke-Checked docker ($compose + @('stop','vector-primary'))
            Invoke-Checked go (@('run','./cmd/mocksite','-mode','sources','-primary',"http://localhost:$primaryPort",
                '-protected',"http://localhost:$protectedPort") + $common)
            Invoke-Checked go (@('run','./cmd/mocksite','-mode','files','-site','mock-protected','-timeout','45s') + $common)
            '{"site":"mock-protected","searchable":7}' | Set-Content -Encoding UTF8 (Join-Path $Evidence 'protected-progress.json')
            $firing = Wait-VectorReceipt 'firing' $faultAt ([datetime]::MinValue)
            $firing | ConvertTo-Json -Depth 8 | Set-Content -Encoding UTF8 (Join-Path $Evidence 'alert-firing.json')
        } finally {
            Invoke-Checked docker ($compose + @('start','vector-primary'))
        }
        Invoke-Checked go (@('run','./cmd/mocksite','-mode','files','-site','mock-primary','-timeout','90s') + $common)
        $resolved = Wait-VectorReceipt 'resolved' $faultAt (([datetime]$firing.starts_at).ToUniversalTime())
        $resolved | ConvertTo-Json -Depth 8 | Set-Content -Encoding UTF8 (Join-Path $Evidence 'alert-resolved.json')
        '{"site":"mock-primary","searchable":7}' | Set-Content -Encoding UTF8 (Join-Path $Evidence 'primary-recovery.json')
        foreach ($site in 'mock-primary','mock-protected') {
            Invoke-Checked docker ($compose + @('run','--rm','--no-deps','-T',$site,'-mode','relay','-once',
                '-seed',$settings['MOCK_SEED'],'-timeout','90s')) |
                Set-Content -Encoding UTF8 (Join-Path $Evidence "relay-$site.ndjson")
        }
    }
    'Stop' {
        Invoke-Checked docker ($compose + @('stop'))
    }
}
