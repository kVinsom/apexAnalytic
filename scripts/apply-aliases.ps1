$ErrorActionPreference='Stop'
# Additive query fields: source envelopes, IDs and fingerprints stay unchanged.
$template=Get-Content deploy/elasticsearch/template.json -Raw -Encoding UTF8 | ConvertFrom-Json
$aliases=Get-Content deploy/elasticsearch/aliases.json -Raw -Encoding UTF8 | ConvertFrom-Json
foreach($property in $aliases.properties.PSObject.Properties){
  if($property.Name -eq 'event'){
    foreach($field in $property.Value.properties.PSObject.Properties){$template.template.mappings.properties.event.properties | Add-Member -NotePropertyName $field.Name -NotePropertyValue $field.Value -Force}
  }else{$template.template.mappings.properties | Add-Member -NotePropertyName $property.Name -NotePropertyValue $property.Value -Force}
}
$url=if($env:ES_URL){$env:ES_URL}else{'http://localhost:9200'}
$headers=@{}
if($env:ES_API_KEY){$headers.Authorization="ApiKey $env:ES_API_KEY"}
$body=$template | ConvertTo-Json -Depth 30 -Compress
Invoke-RestMethod -Method Put -Uri "$url/_index_template/apex-v1" -Headers $headers -ContentType 'application/json' -Body $body | Out-Null
$mapping=$aliases | ConvertTo-Json -Depth 30 -Compress
Invoke-RestMethod -Method Put -Uri "$url/apex-v1-*/_mapping" -Headers $headers -ContentType 'application/json' -Body $mapping | Out-Null
Write-Output 'Applied additive ECS query aliases to existing indices and the template.'
