#requires -Version 5.1
[CmdletBinding()]
param([switch]$IncludeSql,[switch]$IncludeQualification,[switch]$SkipPackage)
$ErrorActionPreference='Stop'
$root=Split-Path -Parent $PSScriptRoot
if($IncludeQualification){$IncludeSql=$true}
Import-Module (Join-Path $PSScriptRoot 'verification/Dcs.Verification.psm1') -Force
$directory=Join-Path $root ('.local/verification-'+[guid]::NewGuid().ToString('N'))
[void](New-Item -ItemType Directory -Path $directory)
$ownership=[IO.File]::Open((Join-Path $root '.local/verification.lock'),[IO.FileMode]::OpenOrCreate,[IO.FileAccess]::ReadWrite,[IO.FileShare]::None)
$context=@{Directory=$directory;Steps=(New-Object 'System.Collections.Generic.List[object]')}
$passed=$false;$fingerprint=$null
$skipped=@('Hosted CI deferred by owner','Production proxy/SCM/identity qualification excluded','24/72-hour soaks deferred by owner','Deployed full-volume/resource-pressure/restore qualification excluded')
if(-not $IncludeSql){$skipped+='Docker SQL integration not requested'}
if(-not $IncludeQualification){$skipped+='Full-volume SQL and below/above-capacity negative pressure not requested'}
if($SkipPackage){$skipped+='Package build and extraction validation explicitly skipped'}
$resolver=$env:MSBuildEnableWorkloadResolver;$env:MSBuildEnableWorkloadResolver='false'
$saved=@{};foreach($entry in Get-ChildItem Env:DCS_*){$saved[$entry.Name]=$entry.Value;[Environment]::SetEnvironmentVariable($entry.Name,$null)}
function Step([string]$Name,[string]$Command,[string[]]$Arguments,[string]$Working=$root){Invoke-DcsVerificationStep $context $Name $Command $Arguments $Working}
function InventoryHash($Inventory){
    $sha=[Security.Cryptography.SHA256]::Create()
    try{return ([BitConverter]::ToString($sha.ComputeHash([Text.Encoding]::UTF8.GetBytes(($Inventory|ConvertTo-Json -Depth 4 -Compress))))).Replace('-','').ToLowerInvariant()}finally{$sha.Dispose()}
}
try{
    foreach($command in @('cargo','rustc','dotnet','npm.cmd','node','rg','powershell.exe')){$null=Get-Command $command -ErrorAction Stop}
    $inputs=Get-DcsSourceInventory $root
    $fingerprint=InventoryHash $inputs
    $inputs|ConvertTo-Json -Depth 4|Set-Content -LiteralPath (Join-Path $directory 'inputs.json') -Encoding UTF8
    Step 'rust-version' 'rustc' @('--version')
    Step 'dotnet-versions' 'dotnet' @('--list-sdks')
    Step 'dotnet-runtimes' 'dotnet' @('--list-runtimes')
    Step 'node-version' 'node' @('--version')
    Step 'developer-docs' 'node' @('tests/documentation.mjs')
    Step 'web-install' 'npm.cmd' @('ci') (Join-Path $root 'web')
    Step 'web-tests' 'npm.cmd' @('test') (Join-Path $root 'web')
    Step 'web-build' 'npm.cmd' @('run','build') (Join-Path $root 'web')
    Step 'rust-format' 'cargo' @('fmt','--all','--','--check')
    Step 'rust-tests-and-generation-drift' 'cargo' @('test','--locked','--all-targets')
    Step 'rust-lint' 'cargo' @('clippy','--locked','--all-targets','--','-D','warnings')
    $releaseManifest=Join-Path $directory 'release.json'
    Step 'release-build' 'powershell.exe' @('-NoProfile','-File',(Join-Path $PSScriptRoot 'verification/build-release.ps1'),'-ResultFile',$releaseManifest,'-SourceFingerprint',$fingerprint)
    $server=(Get-Content -LiteralPath $releaseManifest -Raw|ConvertFrom-Json).ServerExecutable
    foreach($framework in @('net8.0','net10.0')){
        $suffix=$framework.Replace('.','-')
        Step ('sdk-live-'+$suffix) 'powershell.exe' @('-NoProfile','-File',(Join-Path $PSScriptRoot 'test-dotnet.ps1'),'-NoBuild','-ServerExecutable',$server,'-Framework',$framework)
        Step ('mmap-lifecycle-'+$suffix) 'powershell.exe' @('-NoProfile','-File',(Join-Path $PSScriptRoot 'test-mmap-lifecycle.ps1'),'-ServerExecutable',$server,'-Framework',$framework)
        Step ('partial-transports-'+$suffix) 'powershell.exe' @('-NoProfile','-File',(Join-Path $PSScriptRoot 'test-partial-availability.ps1'),'-ServerExecutable',$server,'-Framework',$framework)
        Step ('schema-nullable-'+$suffix) 'powershell.exe' @('-NoProfile','-File',(Join-Path $PSScriptRoot 'test-schema-sdk.ps1'),'-Framework',$framework)
        Step ('compatibility-'+$suffix) 'powershell.exe' @('-NoProfile','-File',(Join-Path $PSScriptRoot 'test-compatibility.ps1'),'-Framework',$framework)
        Step ('expanded-registry-'+$suffix) 'powershell.exe' @('-NoProfile','-File',(Join-Path $PSScriptRoot 'test-registry-sdk.ps1'),'-WithService','-WithValues','-Framework',$framework)
    }
    Step 'sets-only-registry' 'powershell.exe' @('-NoProfile','-File',(Join-Path $PSScriptRoot 'test-registry-sdk.ps1'),'-WithService','-OnlySets')
    foreach($test in @('config','monitor','deploy-plan')){
        Step ('native-'+$test) 'powershell.exe' @('-NoProfile','-File',(Join-Path $PSScriptRoot ('test-'+$test+'.ps1')),'-ServerExecutable',$server)
    }
    Step 'native-monitor-faults' 'powershell.exe' @('-NoProfile','-File',(Join-Path $PSScriptRoot 'test-monitor-faults.ps1'))
    if($IncludeSql){
        Step 'isolated-sql' 'powershell.exe' @('-NoProfile','-File',(Join-Path $PSScriptRoot 'test-sql-migrations.ps1'))
        Step 'isolated-sql-backup-restore' 'powershell.exe' @('-NoProfile','-File',(Join-Path $PSScriptRoot 'test-sql-restore.ps1'))
    }
    if($IncludeQualification){
        Step 'native-process-memory-pressure' 'powershell.exe' @('-NoProfile','-File',(Join-Path $PSScriptRoot 'test-resource-pressure.ps1'),'-ServerExecutable',$server)
        Step 'full-volume-sql' 'powershell.exe' @('-NoProfile','-File',(Join-Path $PSScriptRoot 'test-sql-volume.ps1'))
        Step 'negative-pressure-build' 'dotnet' @('build','dotnet/Dcs.Cache.NegativePressure','-c','Release','--nologo')
        foreach($load in @(@('below-capacity',100),@('overload',50000))){
            $arguments=@('-NoProfile','-File',(Join-Path $PSScriptRoot 'test-negative-pressure.ps1'),'-Clients','2','-Concurrency','4','-Capacity','100000','-Duration','125','-Rate',[string]$load[1],'-NoBuild','-ServerExecutable',$server)
            if($load[0] -eq 'overload'){$arguments+='-ExpectOverload'}
            Step ('negative-pressure-'+$load[0]) 'powershell.exe' $arguments
        }
    }
    Step 'nginx-tls-readiness-drain' 'powershell.exe' @('-NoProfile','-File',(Join-Path $PSScriptRoot 'test-nginx.ps1'),'-ServerExecutable',$server)
    if(-not $SkipPackage){
        $bundleResult=Join-Path $directory 'bundle.json'
        Step 'package-build' 'powershell.exe' @('-NoProfile','-File',(Join-Path $PSScriptRoot 'build-bundle.ps1'),'-SourceFingerprint',$fingerprint,'-ResultFile',$bundleResult,'-ReleaseManifest',$releaseManifest)
        $bundle=Get-Content -LiteralPath $bundleResult -Raw|ConvertFrom-Json
        Step 'package-extracted-validation' 'powershell.exe' @('-NoProfile','-File',(Join-Path $PSScriptRoot 'test-package.ps1'),'-ArchivePath',$bundle.ArchivePath,'-ExpectedSourceFingerprint',$fingerprint,'-ExpectedArchiveSha256',$bundle.ArchiveSha256)
        Step 'package-rejection-checks' 'powershell.exe' @('-NoProfile','-File',(Join-Path $PSScriptRoot 'test-package-integrity.ps1'),'-ArchivePath',$bundle.ArchivePath)
    }
    if((InventoryHash (Get-DcsSourceInventory $root)) -ne $fingerprint){throw 'Verification inputs changed during the run; rerun against stable sources.'}
    $passed=$true
}finally{
    $env:MSBuildEnableWorkloadResolver=$resolver
    foreach($entry in Get-ChildItem Env:DCS_*){[Environment]::SetEnvironmentVariable($entry.Name,$null)}
    foreach($name in $saved.Keys){[Environment]::SetEnvironmentVariable($name,$saved[$name])}
    Write-DcsVerificationReport $context $passed $skipped $fingerprint
    Write-Output ('Evidence: '+$directory)
    $ownership.Dispose()
}
