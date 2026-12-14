#requires -Version 5.1
param(
    [ValidateRange(1,32)][int]$Clients=4,
    [ValidateRange(1,64)][int]$Concurrency=4,
    [ValidateRange(1000,1000000)][int]$Capacity=100000,
    [ValidateRange(120,86400)][double]$Duration=125,
    [ValidateRange(0,50000)][double]$Rate=0,
    [ValidateRange(1024,65535)][int]$Port=17250,
    [string]$OutputDirectory,
    [string]$ServerExecutable,
    [switch]$ExpectOverload,
    [switch]$NoBuild
)
$ErrorActionPreference='Stop'
$root=Split-Path -Parent $PSScriptRoot
$oldResolver=$env:MSBuildEnableWorkloadResolver
try {
    $env:MSBuildEnableWorkloadResolver='false'
    if (-not $OutputDirectory) { $OutputDirectory=Join-Path $root ('benchmarks/results/negative-pressure-'+(Get-Date -Format 'yyyyMMdd-HHmmss')) }
    $OutputDirectory=[IO.Path]::GetFullPath($OutputDirectory)
    if (Test-Path -LiteralPath $OutputDirectory) { throw 'Pressure output must be a new directory.' }
    if (-not $NoBuild) {
        Push-Location $root
        try {
            dotnet build dotnet/Dcs.Cache.NegativePressure -c Release --nologo
            if ($LASTEXITCODE -ne 0) { throw 'Pressure harness build failed' }
            cargo build --bin dcs-cache-service
            if ($LASTEXITCODE -ne 0) { throw 'Debug service build failed' }
        } finally { Pop-Location }
    }
    if(-not $ServerExecutable){$ServerExecutable=Join-Path $root 'target/debug/dcs-cache-service.exe'}
    $app=Join-Path $root 'dotnet/Dcs.Cache.NegativePressure/bin/Release/net10.0/Dcs.Cache.NegativePressure.dll'
    $culture=[Globalization.CultureInfo]::InvariantCulture
    & dotnet $app --workspace $root --output $OutputDirectory --server $ServerExecutable --url ('http://127.0.0.1:'+$Port+'/') --clients $Clients --concurrency $Concurrency --capacity $Capacity --duration $Duration.ToString($culture) --rate $Rate.ToString($culture) --expect-overload $ExpectOverload.IsPresent.ToString()
    $exitCode=$LASTEXITCODE
    if ($exitCode -ne 0) { throw ('Negative pressure scenario failed (exit '+$exitCode+'); inspect '+$OutputDirectory) }
    Write-Output ('Evidence saved to '+$OutputDirectory)
} finally { $env:MSBuildEnableWorkloadResolver=$oldResolver }
