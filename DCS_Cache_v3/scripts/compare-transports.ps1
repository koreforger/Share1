param([double]$Duration=8,[double]$Warmup=2,[string]$Concurrency='1,2,4,8,16,32,64',[int]$WealthCount=33000000,[int]$GeoCount=500000,[switch]$NoBuild)
$ErrorActionPreference='Stop'
$root=Split-Path -Parent $PSScriptRoot
$destination=Join-Path $root ('benchmarks/results/comparison-'+(Get-Date -Format 'yyyyMMdd-HHmmss'))
New-Item -ItemType Directory -Path $destination -Force|Out-Null
$common=@{WealthCount=$WealthCount;PaymentCount=10000;GeoCount=$GeoCount;Concurrency=$Concurrency;Duration=$Duration;Warmup=$Warmup;BatchSize=10;Workload='mixed'}
foreach($mode in @('rest-json','rest-binary','mmap')){
    $transport=if($mode -eq 'mmap'){'mmap'}else{'rest'}
    $protocol=if($mode -eq 'rest-binary'){'binary'}else{'json'}
    & (Join-Path $PSScriptRoot 'stress-cache.ps1') @common -Transport $transport -Protocol $protocol -OutputDir (Join-Path $destination $mode) -NoBuild:($NoBuild -or $mode -ne 'rest-json')
}
& (Join-Path $PSScriptRoot 'stress-cache.ps1') -WealthCount $WealthCount -PaymentCount 10000 -GeoCount $GeoCount -Transport mmap -Style direct -Workload wealth -Concurrency $Concurrency -BatchSize 10 -Duration $Duration -Warmup $Warmup -OutputDir (Join-Path $destination 'mmap-direct') -NoBuild
$rows=foreach($directory in Get-ChildItem -LiteralPath $destination -Directory){
    $report=Get-Content -LiteralPath (Join-Path $directory.FullName 'stress.json') -Raw|ConvertFrom-Json
    foreach($phase in $report.Phases){[pscustomobject]@{Mode=$directory.Name;Concurrency=$phase.Concurrency;OpsPerSecond=$phase.OperationsPerSecond;P99BatchMs=$phase.P99Ms;HttpLookups=$phase.ActualHttpLookupRequests;Passed=$phase.Passed;Memory=$phase.Resources}}
}
$rows|ConvertTo-Json -Depth 15|Set-Content -LiteralPath (Join-Path $destination 'comparison.json')
$rows|Select-Object Mode,Concurrency,OpsPerSecond,P99BatchMs,HttpLookups,Passed|Export-Csv -NoTypeInformation -LiteralPath (Join-Path $destination 'comparison.csv')
Write-Output "Comparison saved to $destination"
