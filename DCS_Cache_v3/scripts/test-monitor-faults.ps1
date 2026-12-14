#requires -Version 5.1
$ErrorActionPreference='Stop';$root=Split-Path -Parent $PSScriptRoot
$directory=Join-Path $root ('.local/monitor-faults-'+[guid]::NewGuid().ToString('N'));[void][IO.Directory]::CreateDirectory($directory)
$node=$null;$monitor=$null;$passed=$false;$token=[guid]::NewGuid().ToString('N');$oldFixture=$env:DCS_MONITOR_FIXTURE_TOKEN;$oldToken=$env:DCS_MONITOR_TOKEN
function Assert([bool]$Condition,[string]$Message){if(-not $Condition){throw $Message}}
function Events {try{return @(Get-Content -LiteralPath (Join-Path $directory 'samples/events.jsonl') -ErrorAction Stop|ForEach-Object {$_|ConvertFrom-Json})}catch{return @()}}
try {
    $env:DCS_MONITOR_FIXTURE_TOKEN=$token;$env:DCS_MONITOR_TOKEN=$token
    $node=Start-Process -FilePath (Get-Command node).Source -ArgumentList @('--expose-gc',('"'+(Join-Path $root 'tests/monitor-fixture/server.mjs')+'"'),('"'+$directory+'"')) -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $directory 'node.out') -RedirectStandardError (Join-Path $directory 'node.err')
    $watch=[Diagnostics.Stopwatch]::StartNew();while(-not (Test-Path -LiteralPath (Join-Path $directory 'endpoint.json'))){if($node.HasExited -or $watch.Elapsed.TotalSeconds -gt 10){throw 'Owned monitor fixture failed.'};Start-Sleep -Milliseconds 50}
    $port=(Get-Content -LiteralPath (Join-Path $directory 'endpoint.json') -Raw|ConvertFrom-Json).port;$endpoint='http://127.0.0.1:'+$port+'/';$headers=@{Authorization=('Bearer '+$token)}
    # Warm parser/runtime before setting the real process-memory threshold.
    Invoke-RestMethod ($endpoint+'health/cache') -Headers $headers|Out-Null;$node.Refresh();$baseline=$node.PrivateMemorySize64
    $snapshots=Join-Path $directory 'snapshots';[void][IO.Directory]::CreateDirectory($snapshots)
    $orphan=Join-Path $snapshots '1-owned-orphan.snapshot';$file=[IO.File]::Create($orphan);try{$file.SetLength(2MB)}finally{$file.Dispose()}
    $partial=Join-Path $snapshots '1-owned.snapshot.partial-fixture';[IO.File]::WriteAllText($partial,'partial');[IO.File]::SetLastWriteTimeUtc($partial,[DateTime]::UtcNow.AddHours(-1))
    $policy=Join-Path $directory 'policy.json'
    @{RaiseAfterSamples=2;ClearAfterSamples=2;MaxPrivateBytes=($baseline+32MB);MaxPrivateGrowthBytesPerMinute=0;MinAvailablePhysicalBytes=0;MaxCommitFraction=0;MinDiskFreeBytes=0;MaxHealthLatencyMs=100;MaxLookupLatencyMs=100;MaxSnapshotAgeSeconds=1;MaxBuildDurationSeconds=1;MaxUnreferencedSnapshotBytes=1MB;MaxPartialAgeSeconds=1}|ConvertTo-Json|Set-Content -LiteralPath $policy -Encoding UTF8
    $probe=Join-Path $directory 'probe.json';' {"operations":[{"operation":"wealth_clients_exists","account_number":1}]}'|Set-Content -LiteralPath $probe -Encoding UTF8
    Invoke-RestMethod ($endpoint+'control/fault') -Method Post -Headers $headers|Out-Null
    $monitor=Start-Process -FilePath (Get-Command powershell.exe).Source -ArgumentList @('-NoProfile','-File',('"'+(Join-Path $PSScriptRoot 'monitor-cache.ps1')+'"'),'-Endpoint',$endpoint,'-ProcessId',[string]$node.Id,'-SnapshotRoot',('"'+$snapshots+'"'),'-OutputDirectory',('"'+(Join-Path $directory 'samples')+'"'),'-PolicyFile',('"'+$policy+'"'),'-LookupProbeFile',('"'+$probe+'"'),'-MaxSamples','12','-IntervalSeconds','0.1') -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $directory 'monitor.out') -RedirectStandardError (Join-Path $directory 'monitor.err')
    $null=$monitor.Handle # Cache the native process handle before it exits (PS5.1).
    $required=@('private_memory','health_slow','lookup_slow','build_stuck','refresh_failed','dataset_age_1','metadata_unverified','retained_snapshots','partial_download_age')
    $watch.Restart();do{
        $events=@(Events);$raised=@($events|Where-Object Kind -eq 'alert'|ForEach-Object Rule)
        if(@($required|Where-Object {$_ -notin $raised}).Count -eq 0){break}
        if($monitor.HasExited -or $watch.Elapsed.TotalSeconds -gt 40){throw 'Required live fault alerts did not arrive.'};Start-Sleep -Milliseconds 100
    }while($true)
    Invoke-RestMethod ($endpoint+'control/healthy') -Method Post -Headers $headers|Out-Null
    Remove-Item -LiteralPath $orphan,$partial
    $watch.Restart();while(-not $monitor.HasExited){if($watch.Elapsed.TotalSeconds -gt 45){throw 'Owned monitor did not finish.'};Start-Sleep -Milliseconds 100}
    $monitor.WaitForExit()
    Assert ($monitor.ExitCode -eq 0) 'Monitor did not recover cleanly.'
    $events=@(Events);$recoveries=@($events|Where-Object Kind -eq 'recovery'|ForEach-Object Rule)
    foreach($rule in $required){Assert ($rule -in $recoveries) ('Missing recovery '+$rule)}
    foreach($file in Get-ChildItem -LiteralPath (Join-Path $directory 'samples') -File){if($file.Extension -in @('.jsonl','.csv')){Assert (-not ([IO.File]::ReadAllText($file.FullName).Contains($token))) 'Fixture token leaked into monitor evidence.'}}
    $passed=$true
}finally {
    foreach($process in @($monitor,$node)){if($process -and -not $process.HasExited){Stop-Process -Id $process.Id;$process.WaitForExit()}}
    $env:DCS_MONITOR_FIXTURE_TOKEN=$oldFixture;$env:DCS_MONITOR_TOKEN=$oldToken
    [ordered]@{Passed=$passed;ProductionQualified=$false;AlertAndRecoveryRules=$required;BaselinePrivateBytes=$baseline;AllocatedFixtureBytes=64MB;Utc=[DateTime]::UtcNow.ToString('o');Note='Actual owned Node memory and disk files; controlled service diagnostics/delays; native PS5.1 monitor. Production event-log/collector and whole-host disk/commit remain separate.'}|ConvertTo-Json -Depth 5|Set-Content -LiteralPath (Join-Path $directory 'result.json') -Encoding UTF8
    Write-Output ('Evidence: '+$directory)
}
