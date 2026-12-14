#requires -Version 5.1
param([Parameter(Mandatory=$true)][string]$ServerExecutable,[ValidateSet('net8.0','net10.0')][string]$Framework='net10.0')
$ErrorActionPreference='Stop';$root=Split-Path -Parent $PSScriptRoot
$directory=Join-Path $root ('.local/mmap-lifecycle-'+[guid]::NewGuid().ToString('N'))
$resolver=$env:MSBuildEnableWorkloadResolver;$env:MSBuildEnableWorkloadResolver='false'
try {
    & dotnet build (Join-Path $root 'tests/mmap-lifecycle') -c Release -f $Framework --nologo
    if($LASTEXITCODE -ne 0){throw 'Mmap lifecycle fixture build failed.'}
    & dotnet (Join-Path $root ('tests/mmap-lifecycle/bin/Release/'+$Framework+'/MmapLifecycle.dll')) $ServerExecutable $root $directory
    if($LASTEXITCODE -ne 0){throw ('Mmap lifecycle failed; inspect '+$directory)}
    Write-Output ('Evidence: '+$directory)
}finally{$env:MSBuildEnableWorkloadResolver=$resolver}
