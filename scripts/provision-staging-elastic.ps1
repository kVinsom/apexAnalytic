param(
    [Parameter(Mandatory=$true)][string]$Elasticsearch,
    [Parameter(Mandatory=$true)][string]$Kibana
)
$ErrorActionPreference = 'Stop'
if (-not $env:APEX_ELASTIC_BOOTSTRAP_KEY) { throw 'Set APEX_ELASTIC_BOOTSTRAP_KEY for role provisioning' }
$headers = @{ Authorization = "ApiKey $env:APEX_ELASTIC_BOOTSTRAP_KEY"; 'kbn-xsrf' = 'apex-role-bootstrap' }
$elastic = $Elasticsearch.TrimEnd('/')
$kib = $Kibana.TrimEnd('/')

function Put-Role([string]$Url, [hashtable]$Body) {
    $json = $Body | ConvertTo-Json -Depth 10 -Compress
    $result = Invoke-WebRequest -UseBasicParsing -Method Put -Uri $Url -Headers $headers -ContentType 'application/json' -Body $json
    if ($result.StatusCode -notin 200,204) { throw "Unexpected role provisioning HTTP $($result.StatusCode)" }
}

Put-Role "$elastic/_security/role/apex_indexer" @{
    cluster = @('monitor')
    indices = @(@{
        names = @('apex-v1-*')
        privileges = @('create_doc','auto_configure','read','view_index_metadata')
    })
}
Put-Role "$elastic/_security/role/apex_maintenance" @{
    cluster = @('manage')
    indices = @(@{
        names = @('apex-v1-*','restored-*')
        privileges = @('manage','delete_index','view_index_metadata')
    })
}
foreach ($site in 'mock-primary','mock-protected') {
    Put-Role "$kib/api/security/role/apex_$($site.Replace('-', '_'))_reader" @{
        elasticsearch = @{
            cluster = @()
            indices = @(@{names = @("apex-v1-$site-*"); privileges = @('read','view_index_metadata')})
        }
        kibana = @(@{base = @(); feature = @{discover = @('read')}; spaces = @('default')})
    }
}
