#requires -Version 5.1
[CmdletBinding()]
param([ValidatePattern('^([a-f0-9]{64}|unverified)$')][string]$SourceFingerprint='unverified',[string]$ResultFile,[string]$ReleaseManifest)
$ErrorActionPreference='Stop'
$root=Split-Path -Parent $PSScriptRoot
Import-Module (Join-Path $PSScriptRoot 'verification/Dcs.Verification.psm1') -Force
$run=[guid]::NewGuid().ToString('N')
$directory=Join-Path $root ('.local/package-build-'+$run);[void](New-Item -ItemType Directory -Path $directory)
$context=@{Directory=$directory;Steps=(New-Object 'System.Collections.Generic.List[object]')}
$version=[regex]::Match((Get-Content -LiteralPath (Join-Path $root 'Cargo.toml') -Raw),'(?m)^version\s*=\s*"([0-9]+\.[0-9]+\.[0-9]+)"').Groups[1].Value
if(-not $version){throw 'Cannot determine package version.'}
$bundle=Join-Path $root ('artifacts/DcsCache-'+$version+'-win-x64-'+$run)
if(Test-Path -LiteralPath $bundle){throw 'Refusing to overwrite an existing package.'}
[void](New-Item -ItemType Directory -Path $bundle)
$passed=$false;$resolver=$env:MSBuildEnableWorkloadResolver;$env:MSBuildEnableWorkloadResolver='false'
function Step([string]$Name,[string]$Command,[string[]]$Arguments){Invoke-DcsVerificationStep $context $Name $Command $Arguments $root}
try{
    if(-not $ReleaseManifest){$ReleaseManifest=Join-Path $directory 'release.json';Step 'release-build' 'powershell.exe' @('-NoProfile','-File',(Join-Path $PSScriptRoot 'verification/build-release.ps1'),'-ResultFile',$ReleaseManifest,'-SourceFingerprint',$SourceFingerprint)}
    $release=Get-Content -LiteralPath $ReleaseManifest -Raw|ConvertFrom-Json
    if(-not $release.Passed -or $release.SourceFingerprint -ne $SourceFingerprint -or (Get-FileHash -LiteralPath $release.ServerExecutable -Algorithm SHA256).Hash -ne $release.ServerSha256 -or (Get-FileHash -LiteralPath $release.ContractGenerator -Algorithm SHA256).Hash -ne $release.GeneratorSha256){throw 'Release build provenance or binary hash mismatch.'}
    foreach($name in @('server','client','packages','contracts','web','scripts','sql','docs')){[void](New-Item -ItemType Directory -Path (Join-Path $bundle $name))}
    Copy-Item -LiteralPath $release.ServerExecutable -Destination (Join-Path $bundle 'server/dcs-cache-service.exe')
    Copy-Item -LiteralPath $release.ContractGenerator -Destination (Join-Path $bundle 'server/contract-gen.exe')
    Copy-Item -LiteralPath (Join-Path $root 'contracts/datasets.json') -Destination (Join-Path $bundle 'contracts')
    foreach($name in @('examples','compatibility')){Copy-Item -LiteralPath (Join-Path $root ('contracts/'+$name)) -Destination (Join-Path $bundle 'contracts') -Recurse}
    Step 'sql-registration' $release.ContractGenerator @('--sql-registration',(Join-Path $root 'contracts/datasets.json'),(Join-Path $bundle 'contracts/registration.sql'))
    Step 'schema-metadata' $release.ContractGenerator @('--metadata',(Join-Path $root 'contracts/datasets.json'),(Join-Path $bundle 'contracts/schema-metadata.json'))
    foreach($framework in @('net8.0','net10.0')){
        Step ('publish-'+$framework.Replace('.','-')) 'dotnet' @('publish',(Join-Path $root 'dotnet/Dcs.MemLib.Sample/Dcs.MemLib.Sample.csproj'),'-c','Release','--framework',$framework,('-p:DcsExecutableFramework='+$framework),'--self-contained','false','--output',(Join-Path $bundle ('client/'+$framework)))
    }
    foreach($project in @('Dcs.MemLib','Dcs.MemLib.DependencyInjection')){
        Step ('pack-'+$project.ToLowerInvariant().Replace('.','-')) 'dotnet' @('pack',(Join-Path $root ('dotnet/'+$project+'/'+$project+'.csproj')),'-c','Release','--output',(Join-Path $bundle 'packages'))
    }
    # Generate tiny synthetic examples; never package operator-supplied source data.
    Step 'synthetic-example-data' 'dotnet' @((Join-Path $bundle 'client/net10.0/Dcs.MemLib.Sample.dll'),'prepare-data','--data-dir',(Join-Path $bundle 'data'),'--wealth-count','100','--payment-count','20','--geo-count','30')
    Copy-Item -LiteralPath (Join-Path $root 'web/dist') -Destination (Join-Path $bundle 'web') -Recurse
    Copy-Item -LiteralPath (Join-Path $root 'sql/migrations') -Destination (Join-Path $bundle 'sql') -Recurse
    Copy-Item -LiteralPath (Join-Path $root 'deploy') -Destination $bundle -Recurse
    Copy-Item -LiteralPath (Join-Path $PSScriptRoot 'update-nginx.ps1') -Destination (Join-Path $bundle 'scripts')
    Copy-Item -LiteralPath (Join-Path $PSScriptRoot 'monitor-nginx.ps1') -Destination (Join-Path $bundle 'scripts')
    Copy-Item -LiteralPath (Join-Path $PSScriptRoot 'proxy') -Destination (Join-Path $bundle 'scripts') -Recurse
    foreach($name in @('deploy-cache.ps1','protect-service-secrets.ps1','monitor-cache.ps1','monitor-policy.example.json','register-monitor-task.ps1','remove-monitor-task.ps1','apply-sql-migrations.ps1','register-sql-contract.ps1')){Copy-Item -LiteralPath (Join-Path $PSScriptRoot $name) -Destination (Join-Path $bundle 'scripts')}
    foreach($name in @('deployment','monitor','sql')){Copy-Item -LiteralPath (Join-Path $PSScriptRoot $name) -Destination (Join-Path $bundle 'scripts') -Recurse}
    Get-ChildItem -LiteralPath $root -Filter '*.md' -File|Where-Object {$_.Name -notin @('WORK_LOG.md','ROADMAP.md')}|ForEach-Object {Copy-Item -LiteralPath $_.FullName -Destination (Join-Path $bundle 'docs')}
    @('Development candidate; not production-qualified.','Requires a compatible .NET8 or .NET10 runtime for the corresponding console.','Synthetic examples only. Production secrets, certificates and proxy endpoints are not included.','CI hosting, production proxy deployment and soak qualification are deferred by owner.','Run server/dcs-cache-service.exe with an explicit per-instance profile; see docs/CONFIGURATION.md.')|Set-Content -LiteralPath (Join-Path $bundle 'PACKAGE.txt') -Encoding UTF8
    $prefix=[IO.Path]::GetFullPath($bundle)+[IO.Path]::DirectorySeparatorChar
    $files=@(Get-ChildItem -LiteralPath $bundle -Recurse -File|Sort-Object FullName|ForEach-Object {
        if(($_.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0){throw 'Package contains a reparse point.'}
        [pscustomobject]@{Path=$_.FullName.Substring($prefix.Length).Replace('\','/');Length=$_.Length;Sha256=(Get-FileHash -LiteralPath $_.FullName -Algorithm SHA256).Hash.ToLowerInvariant()}
    })
    [ordered]@{FormatVersion=1;Product='DcsCache';Version=$version;Platform='win-x64';SourceFingerprint=$SourceFingerprint;ContractSha256=(Get-FileHash -LiteralPath (Join-Path $bundle 'contracts/datasets.json') -Algorithm SHA256).Hash.ToLowerInvariant();ProductionQualified=$false;Files=$files}|ConvertTo-Json -Depth 6|Set-Content -LiteralPath (Join-Path $bundle 'bundle-manifest.json') -Encoding UTF8
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    Add-Type -AssemblyName System.IO.Compression
    $archive=$bundle+'.zip';$zip=[IO.Compression.ZipFile]::Open($archive,[IO.Compression.ZipArchiveMode]::Create)
    try{
        foreach($file in Get-ChildItem -LiteralPath $bundle -Recurse -File|Sort-Object FullName){
            $entry=$file.FullName.Substring($prefix.Length).Replace('\','/')
            [void][IO.Compression.ZipFileExtensions]::CreateEntryFromFile($zip,$file.FullName,$entry,[IO.Compression.CompressionLevel]::Optimal)
        }
    }finally{$zip.Dispose()}
    $result=@{BundlePath=$bundle;ArchivePath=$archive;ArchiveSha256=(Get-FileHash -LiteralPath $archive -Algorithm SHA256).Hash.ToLowerInvariant();SourceFingerprint=$SourceFingerprint;ProductionQualified=$false}
    if($ResultFile){$result|ConvertTo-Json|Set-Content -LiteralPath $ResultFile -Encoding UTF8}
    $result|ConvertTo-Json
    $passed=$true
}finally{
    $env:MSBuildEnableWorkloadResolver=$resolver
    Write-DcsVerificationReport $context $passed @('Hosted CI','Production deployment','Soak qualification') $SourceFingerprint
    Write-Output ('Build evidence: '+$directory)
}
