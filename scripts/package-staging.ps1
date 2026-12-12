param(
    [Parameter(Mandatory=$true)][ValidatePattern('^v[0-9]+\.[0-9]+\.[0-9]+(?:-[a-z0-9.-]+)?$')][string]$Version,
    [Parameter(Mandatory=$true)][string]$BuildManifest,
    [Parameter(Mandatory=$true)][string]$OutputDirectory
)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
$build = Get-Content -LiteralPath $BuildManifest -Raw | ConvertFrom-Json
if ($build.ImageID -notmatch '^sha256:[0-9a-f]{64}$' -or $build.SourceDigest -notmatch '^[0-9a-f]{64}$') {
    throw 'Packaging requires the immutable ID and source digest from cmd/deploy -build-only'
}
$inspect = docker image inspect $build.ImageID | ConvertFrom-Json
if ($LASTEXITCODE -ne 0 -or $inspect.Config.Labels.'org.opencontainers.image.source-digest' -ne $build.SourceDigest) {
    throw 'Image and build manifest source digests differ'
}
$current = go run ./cmd/deploy -source-digest
if ($LASTEXITCODE -ne 0 -or $current -ne $build.SourceDigest) { throw 'Install files differ from the image build inputs' }
$commit = git rev-parse HEAD
if ($LASTEXITCODE -ne 0) { throw 'Could not identify the source checkout' }
$dirty = [bool](git status --porcelain --untracked-files=normal)
if ($LASTEXITCODE -ne 0) { throw 'Could not inspect the source checkout' }

$output = [IO.Path]::GetFullPath($OutputDirectory)
if (Test-Path -LiteralPath $output) { throw 'Choose a fresh packaging output directory' }
New-Item -ItemType Directory -Path $output | Out-Null
$name = "apexanalytic-$Version"
$bundle = Join-Path $output $name
New-Item -ItemType Directory -Path $bundle | Out-Null
foreach ($path in 'go.mod','go.sum','DEVELOPMENT.md','compose.yaml','compose.staging.yaml','compose.ha.yaml',
    'cmd','internal','pkg','schemas','deploy','examples','fixtures','scripts','docs') {
    Copy-Item -LiteralPath $path -Destination $bundle -Recurse
}

$image = "apexanalytic:$Version"
$existing = docker image ls --filter "reference=$image" --no-trunc --format '{{.ID}}'
if ($LASTEXITCODE -ne 0 -or ($existing -and $existing -ne $build.ImageID)) {
    throw 'Release version is already bound to a different image'
}
docker image tag $build.ImageID $image
if ($LASTEXITCODE -ne 0) { throw 'Could not add the local release tag' }
$imageTar = Join-Path $bundle 'apexanalytic-image.tar'
docker image save --output $imageTar $image
if ($LASTEXITCODE -ne 0) { throw 'Could not save the local release image' }
$hash = (Get-FileHash -Algorithm SHA256 -LiteralPath $imageTar).Hash.ToLowerInvariant()
@{
    version = $Version
    image = $image
    image_id = $build.ImageID
    image_sha256 = $hash
    source_digest = $build.SourceDigest
    workspace_head = $commit
    source_is_dirty = $dirty
    staging = 'local'
} | ConvertTo-Json | Set-Content -Encoding UTF8 (Join-Path $bundle 'install-manifest.json')
$archive = Join-Path $output "$name.tar.gz"
tar -czf $archive -C $output $name
if ($LASTEXITCODE -ne 0) { throw 'Could not archive the install bundle' }
$archiveHash = (Get-FileHash -Algorithm SHA256 -LiteralPath $archive).Hash.ToLowerInvariant()
"$archiveHash  $name.tar.gz" | Set-Content -Encoding ASCII "$archive.sha256"
