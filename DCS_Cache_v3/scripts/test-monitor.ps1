#requires -Version 5.1
param([switch]$SkipLive,[int]$Port=17241,[string]$ServerExecutable)
$ErrorActionPreference='Stop'
Import-Module (Join-Path $PSScriptRoot 'monitor/Dcs.Monitor.psm1') -Force
$root=Split-Path -Parent $PSScriptRoot
if(-not $ServerExecutable){$ServerExecutable=Join-Path $root 'target/debug/dcs-cache-service.exe'}
$directory=Join-Path $root ('.local/monitor-test-'+[guid]::NewGuid().ToString('N'))
[void][IO.Directory]::CreateDirectory($directory)
$passed=0; $failed=0
function Assert($Condition,[string]$Message='Assertion failed') { if (-not $Condition) { throw $Message } }
function Test([string]$Name,[scriptblock]$Action) {
    try { & $Action; $script:passed++; Write-Output ('PASS '+$Name) }
    catch { $script:failed++; Write-Output ('FAIL '+$Name+': '+$_.Exception.Message) }
}
function GoodSample {
    return @{Utc=[DateTime]::UtcNow.ToString('o');ServiceUnavailable=$false;ProcessUnavailable=$false;MetadataUnverified=$false;RefreshFailed=$false;LookupFailed=$false;PrivateBytes=100;Datasets=@()}
}
Test 'stuck build, failed sibling, disk and commit pressure alert and recover without false unknown recovery' {
    $policy=Get-DcsMonitorPolicy;$policy.RaiseAfterSamples=2;$policy.ClearAfterSamples=2
    $parsed=ConvertTo-DcsBuildSample ([pscustomobject]@{state='building';admission=@{oldest_active_build_ms=1000000};datasets=[pscustomobject]@{'1'=@{state='failed'};'3'=@{state='building'}}})
    Assert ($parsed.OldestActiveBuildSeconds -eq 1000 -and $parsed.RefreshFailed)
    $sample=GoodSample;foreach($entry in $parsed.GetEnumerator()){$sample[$entry.Key]=$entry.Value}
    $sample.CommitFraction=0.99;$sample.DiskFreeBytes=1;$sample.UnreferencedSnapshotBytes=2147483648
    $state=@{};$null=Update-DcsMonitorAlerts $state $sample $policy
    $events=@(Update-DcsMonitorAlerts $state $sample $policy)
    foreach($rule in @('build_stuck','refresh_failed','system_commit','disk_free','retained_snapshots')){Assert ($events.Rule -contains $rule) ('Missing '+$rule)}
    $unknown=ConvertTo-DcsBuildSample $null;Assert ($null -eq $unknown.OldestActiveBuildSeconds -and $null -eq $unknown.RefreshFailed)
    $sample.OldestActiveBuildSeconds=$null;$null=Update-DcsMonitorAlerts $state $sample $policy
    Assert $state.build_stuck.Active 'Unknown build duration falsely cleared alert.'
    $sample.OldestActiveBuildSeconds=0;$sample.RefreshFailed=$false;$sample.CommitFraction=0.1;$sample.DiskFreeBytes=10737418240;$sample.UnreferencedSnapshotBytes=0
    $null=Update-DcsMonitorAlerts $state $sample $policy;$events=@(Update-DcsMonitorAlerts $state $sample $policy)
    Assert (@($events|Where-Object Kind -eq 'recovery').Count -eq 5)
    Assert ($null -eq (ConvertTo-DcsBuildSample ([pscustomobject]@{admission=@{oldest_active_build_ms=-1}})).OldestActiveBuildSeconds)
}
Test 'missing snapshot ages remain unknown and unavailable datasets alert independently' {
    $dataset=ConvertTo-DcsDatasetSample ([pscustomobject]@{contract=@{id=1;name='wealth'};generation=0;snapshot_age_ms=$null;source_age_ms=$null;availability='unavailable';enabled=$true})
    Assert ($null -eq $dataset.SnapshotAgeSeconds -and $null -eq $dataset.SourceAgeSeconds)
    $policy=Get-DcsMonitorPolicy;$policy.RaiseAfterSamples=1;$policy.ClearAfterSamples=1
    $sample=GoodSample;$sample.Datasets=@($dataset);$state=@{}
    $events=@(Update-DcsMonitorAlerts $state $sample $policy)
    Assert ($events.Rule -contains 'dataset_unavailable_1')
    $dataset.Unavailable=$null;$null=Update-DcsMonitorAlerts $state $sample $policy
    Assert $state.dataset_unavailable_1.Active 'Unknown availability must not clear an alert.'
    $dataset.Unavailable=$false;$events=@(Update-DcsMonitorAlerts $state $sample $policy)
    Assert ($events.Kind -contains 'recovery')
    $disabled=ConvertTo-DcsDatasetSample ([pscustomobject]@{contract=@{id=2;name='geo'};availability='disabled';snapshot_age_ms=$null})
    Assert ($disabled.Unavailable -eq $false -and $null -eq $disabled.SnapshotAgeSeconds)
    $available=ConvertTo-DcsDatasetSample ([pscustomobject]@{contract=@{id=3;name='payment'};availability='available';snapshot_age_ms=3000;freshness=@{source_age_ms=7000}})
    Assert ($available.SourceAgeSeconds -eq 7 -and $available.SnapshotAgeSeconds -eq 3 -and $available.Unavailable -eq $false)
}
Test 'CSV schema changes rotate the previous schema instead of corrupting rows' {
    $policy=Get-DcsMonitorPolicy;$path=Join-Path $directory 'schema.csv'
    Write-DcsMonitorLog $path '1,2' $policy 'a,b'
    Write-DcsMonitorLog $path '3,4,5' $policy 'a,b,c'
    Assert ((Get-Content -LiteralPath $path)[0] -eq 'a,b,c')
    Assert ((Get-Content -LiteralPath ($path+'.1'))[0] -eq 'a,b')
}
function HistogramFixture([long]$Fast,[long]$Total,[string]$Start='1000') {
    $bounds=@('0.0001','0.0005','0.001','0.005','0.01','0.05','0.1','0.5','1','5','30','+Inf')
    $lines=@('dcs_process_start_time_seconds '+$Start)
    foreach($bound in $bounds){$count=$Fast;if($bound -eq '+Inf'){$count=$Total};$lines+=('dcs_http_request_duration_seconds_bucket{route="lookup",le="'+$bound+'"} '+$count)}
    return $lines -join [char]10
}
Test 'histogram uses interval deltas, minimum volume, invariant bounds and restart reset' {
    $state=@{};$sample=@{Node='one'}
    Update-DcsLookupHistogram $state (HistogramFixture 100 100) $sample
    Assert $sample.LookupHistogramAvailable;Assert ($null -eq $sample.LookupP99UpperBoundMs)
    Update-DcsLookupHistogram $state (HistogramFixture 105 105) $sample
    Assert ($sample.LookupHistogramRequests -eq 5 -and $null -eq $sample.LookupP99UpperBoundMs)
    $oldCulture=[Threading.Thread]::CurrentThread.CurrentCulture
    try {
        [Threading.Thread]::CurrentThread.CurrentCulture=[Globalization.CultureInfo]::GetCultureInfo('de-DE')
        Update-DcsLookupHistogram $state (HistogramFixture 205 205) $sample
        Assert ($sample.LookupP99UpperBoundMs -eq 0.1 -and -not $sample.LookupP99Overflow)
    } finally {[Threading.Thread]::CurrentThread.CurrentCulture=$oldCulture}
    Update-DcsLookupHistogram $state (HistogramFixture 1200 1200 '2000') $sample
    Assert ($null -eq $sample.LookupP99UpperBoundMs) 'New process must not inherit prior histogram.'
    Update-DcsLookupHistogram $state (HistogramFixture 1 1 '2000') $sample
    Assert ($null -eq $sample.LookupHistogramRequests) 'Counter rewind must not manufacture interval samples.'
    Update-DcsLookupHistogram $state 'invalid' $sample
    Assert (-not $sample.LookupHistogramAvailable -and $state.Count -eq 0)
}
Test 'histogram overflow is distinct from exact P99 and low volume never clears an alert' {
    $state=@{};$sample=GoodSample;$sample.Node='one'
    Update-DcsLookupHistogram $state (HistogramFixture 0 0) $sample
    Update-DcsLookupHistogram $state (HistogramFixture 0 100) $sample
    Assert ($sample.LookupP99Overflow -and $null -eq $sample.LookupP99UpperBoundMs)
    $policy=Get-DcsMonitorPolicy;$policy.MaxLookupP99UpperBoundMs=100;$policy.RaiseAfterSamples=1;$policy.ClearAfterSamples=1
    $alerts=@{};$events=@(Update-DcsMonitorAlerts $alerts $sample $policy)
    Assert ($events.Rule -contains 'lookup_p99_overflow')
    Update-DcsLookupHistogram $state (HistogramFixture 1 101) $sample
    $null=Update-DcsMonitorAlerts $alerts $sample $policy
    Assert $alerts.lookup_p99_overflow.Active
    Update-DcsLookupHistogram $state (HistogramFixture 101 201) $sample
    $events=@(Update-DcsMonitorAlerts $alerts $sample $policy)
    Assert ($events.Kind -contains 'recovery')
}
Test 'policy rejects unknown fields and unsafe bounds' {
    $path=Join-Path $directory 'bad.json'; '{"UnknownSetting":1}'|Set-Content -LiteralPath $path
    $rejected=$false; try { $null=Get-DcsMonitorPolicy $path } catch { $rejected=$true }; Assert $rejected
    '{"RaiseAfterSamples":0}'|Set-Content -LiteralPath $path
    $rejected=$false; try { $null=Get-DcsMonitorPolicy $path } catch { $rejected=$true }; Assert $rejected
    $null=Get-DcsMonitorPolicy (Join-Path $PSScriptRoot 'monitor-policy.example.json')
}
Test 'memory persistence, recovery hysteresis and no repeat alerts' {
    $policy=Get-DcsMonitorPolicy; $policy.RaiseAfterSamples=2; $policy.ClearAfterSamples=2; $policy.MaxPrivateBytes=1000
    $state=@{}; $sample=GoodSample; $sample.PrivateBytes=1100
    Assert (@(Update-DcsMonitorAlerts $state $sample $policy).Count -eq 0)
    $events=@(Update-DcsMonitorAlerts $state $sample $policy); Assert ($events.Count -eq 1 -and $events[0].Kind -eq 'alert')
    Assert (@(Update-DcsMonitorAlerts $state $sample $policy).Count -eq 0)
    $sample.PrivateBytes=950
    $null=Update-DcsMonitorAlerts $state $sample $policy; $null=Update-DcsMonitorAlerts $state $sample $policy
    Assert $state.private_memory.Active 'Within hysteresis must not clear an alert.'
    $sample.PrivateBytes=800; $null=Update-DcsMonitorAlerts $state $sample $policy
    $events=@(Update-DcsMonitorAlerts $state $sample $policy); Assert ($events.Count -eq 1 -and $events[0].Kind -eq 'recovery')
}
Test 'unknown readings never falsely clear an alert' {
    $policy=Get-DcsMonitorPolicy; $policy.RaiseAfterSamples=1; $policy.MaxPrivateBytes=1000
    $state=@{}; $sample=GoodSample; $sample.PrivateBytes=2000; $null=Update-DcsMonitorAlerts $state $sample $policy
    $sample.PrivateBytes=$null
    1..5|ForEach-Object { $null=Update-DcsMonitorAlerts $state $sample $policy }
    Assert $state.private_memory.Active
}
Test 'transient latency ignored; sustained latency alerts' {
    $policy=Get-DcsMonitorPolicy; $policy.RaiseAfterSamples=2
    $state=@{}; $sample=GoodSample; $sample.LookupLatencyMs=1000; $null=Update-DcsMonitorAlerts $state $sample $policy
    $sample.LookupLatencyMs=1; $null=Update-DcsMonitorAlerts $state $sample $policy; Assert (-not $state.lookup_slow.Active)
    $sample.LookupLatencyMs=1000; $null=Update-DcsMonitorAlerts $state $sample $policy
    $events=@(Update-DcsMonitorAlerts $state $sample $policy); Assert ($events.Rule -contains 'lookup_slow')
}
Test 'per-dataset age thresholds isolate the affected dataset' {
    $policy=Get-DcsMonitorPolicy; $policy.RaiseAfterSamples=1; $policy.DatasetMaxAgeSeconds=@{'1'=5}
    $state=@{}; $sample=GoodSample; $sample.Datasets=@(@{Id=1;SnapshotAgeSeconds=6},@{Id=2;SnapshotAgeSeconds=6})
    $events=@(Update-DcsMonitorAlerts $state $sample $policy)
    Assert ($events.Count -eq 1 -and $events[0].Rule -eq 'dataset_age_1')
}
Test 'service recovery does not clear a separate metadata outage' {
    $policy=Get-DcsMonitorPolicy; $policy.RaiseAfterSamples=1; $policy.ClearAfterSamples=1
    $state=@{}; $sample=GoodSample; $sample.ServiceUnavailable=$true; $sample.MetadataUnverified=$true
    Assert (@(Update-DcsMonitorAlerts $state $sample $policy).Count -eq 2)
    $sample.ServiceUnavailable=$false; $events=@(Update-DcsMonitorAlerts $state $sample $policy)
    Assert ($events.Count -eq 1 -and $events[0].Rule -eq 'service_unavailable' -and $state.metadata_unverified.Active)
}
Test 'bounded log rotation keeps complete parseable records' {
    $policy=Get-DcsMonitorPolicy; $policy.LogMaxBytes=1024; $policy.LogBackups=2
    $path=Join-Path $directory 'rotation.jsonl'
    foreach ($i in 1..60) { Write-DcsMonitorLog $path (@{Index=$i;Data=('x'*180)}|ConvertTo-Json -Compress) $policy }
    $files=@(Get-ChildItem -LiteralPath $directory -File|Where-Object { $_.Name -like 'rotation.jsonl*' })
    Assert ($files.Count -eq 3)
    foreach ($file in $files) { Assert ($file.Length -le 1024); foreach ($line in Get-Content -LiteralPath $file.FullName) { $null=$line|ConvertFrom-Json } }
}
Test 'incident history truncates to the configured record budget' {
    $policy=Get-DcsMonitorPolicy; $policy.LogMaxBytes=1024
    Export-DcsMonitorIncident $directory @(@{Kind='alert';Rule='test'}) @(@{Data=('x'*5000)}) $policy
    $path=Join-Path $directory 'incidents.jsonl'; Assert ((Get-Item -LiteralPath $path).Length -le 1024)
    $result=Get-Content -LiteralPath $path -Raw|ConvertFrom-Json; Assert $result.Truncated
}
Test 'CSV rotation and empty-file recovery always retain the header' {
    $policy=Get-DcsMonitorPolicy; $policy.LogMaxBytes=1024; $policy.LogBackups=2
    $path=Join-Path $directory 'rotation.csv'; [IO.File]::WriteAllText($path,'')
    foreach ($i in 1..60) { Write-DcsMonitorLog -Path $path -Line ('"'+$i+'","'+('x'*180)+'"') -Policy $policy -Header '"Id","Data"' }
    foreach ($file in Get-ChildItem -LiteralPath $directory -File|Where-Object { $_.Name -like 'rotation.csv*' }) {
        Assert ($file.Length -le 1024)
        Assert ((Get-Content -LiteralPath $file.FullName -TotalCount 1) -eq '"Id","Data"')
        Assert (@(Import-Csv -LiteralPath $file.FullName).Count -gt 0)
    }
}
Test 'native process counters and process identity work on PS5.1' {
    $sample=Get-DcsProcessSample $PID
    Assert ($sample.ProcessAvailable -and $sample.PrivateBytes -gt 0 -and $sample.ProcessIdentity)
    $gone=Get-DcsProcessSample 2147483647; Assert (-not $gone.ProcessAvailable)
}
Test 'rates and growth reset on PID reuse instead of reporting a false spike' {
    $policy=Get-DcsMonitorPolicy; $state=@{}
    $first=GoodSample; $first.ElapsedSeconds=0; $first.ProcessIdentity='22/100'; $first.CpuSeconds=10; $first.PrivateBytes=100; $first.LookupOperationsTotal=100
    $null=Update-DcsMonitorRates $state $first $policy
    $second=GoodSample; $second.ElapsedSeconds=60; $second.ProcessIdentity='22/100'; $second.CpuSeconds=40; $second.PrivateBytes=700; $second.LookupOperationsTotal=700
    $null=Update-DcsMonitorRates $state $second $policy
    Assert ($second.CpuCorePercent -eq 50 -and $second.PrivateGrowthBytesPerMinute -eq 600 -and $second.LookupOperationsPerSecond -eq 10)
    $reused=GoodSample; $reused.ElapsedSeconds=120; $reused.ProcessIdentity='22/200'; $reused.CpuSeconds=1; $reused.PrivateBytes=50000; $reused.LookupOperationsTotal=0
    $event=Update-DcsMonitorRates $state $reused $policy
    Assert ($event.Kind -eq 'process_changed' -and $null -eq $reused.CpuCorePercent -and $null -eq $reused.PrivateGrowthBytesPerMinute -and $null -eq $reused.LookupOperationsPerSecond)
}
Test 'disk accounting protects active and fallback generations' {
    $snapshots=Join-Path $directory 'disk'; [void][IO.Directory]::CreateDirectory($snapshots)
    'current'|Set-Content -LiteralPath (Join-Path $snapshots 'current.snapshot')
    'fallback'|Set-Content -LiteralPath (Join-Path $snapshots 'fallback.snapshot')
    'orphan'|Set-Content -LiteralPath (Join-Path $snapshots 'old.snapshot')
    '{"snapshots":[{"file":"current.snapshot"}]}'|Set-Content -LiteralPath (Join-Path $snapshots 'active.json')
    '{"snapshots":[{"file":"fallback.snapshot"}]}'|Set-Content -LiteralPath (Join-Path $snapshots 'fallback.json')
    $withoutCohort=Get-DcsSnapshotDiskSample $snapshots
    Assert (-not $withoutCohort.SnapshotMetricError -and $withoutCohort.SnapshotFiles -eq 3)
    'cohort'|Set-Content -LiteralPath (Join-Path $snapshots 'cohort.snapshot')
    '{"snapshots":[{"file":"cohort.snapshot"}]}'|Set-Content -LiteralPath (Join-Path $snapshots 'fallback-schema-2.json')
    $sample=Get-DcsSnapshotDiskSample $snapshots
    Assert (-not $sample.SnapshotMetricError) ('Disk sampling failed: '+$sample.SnapshotMetricError)
    Assert ($sample.SnapshotFiles -eq 4 -and $sample.UnreferencedSnapshotBytes -eq (Get-Item -LiteralPath (Join-Path $snapshots 'old.snapshot')).Length)
}
if (-not $SkipLive) {
    Test 'one absolute HTTP deadline also covers a trickling response body' {
        $job=Start-Job -ArgumentList ($Port+1) -ScriptBlock {
            param($TargetPort)
            $listener=New-Object Net.Sockets.TcpListener([Net.IPAddress]::Loopback,$TargetPort)
            $client=$null
            try {
                $listener.Start(); Write-Output 'listening'
                $client=$listener.AcceptTcpClient(); $stream=$client.GetStream()
                $buffer=New-Object byte[] 8192; $null=$stream.Read($buffer,0,$buffer.Length)
                $crlf=[string][char]13+[char]10
                $header=[Text.Encoding]::ASCII.GetBytes('HTTP/1.1 200 OK'+$crlf+'Content-Length: 100000'+$crlf+'Connection: close'+$crlf+$crlf)
                $stream.Write($header,0,$header.Length); $stream.Flush()
                foreach ($i in 1..30) { $stream.WriteByte(32); $stream.Flush(); [Threading.Thread]::Sleep(250) }
            } catch {} finally { if ($client) { $client.Dispose() }; $listener.Stop() }
        }
        try {
            $ready=$false
            foreach ($i in 1..50) { if (@(Receive-Job $job -Keep -ErrorAction SilentlyContinue) -contains 'listening') { $ready=$true;break }; Start-Sleep -Milliseconds 100 }
            Assert $ready
            $result=Invoke-DcsMonitorRequest -Uri ('http://127.0.0.1:'+($Port+1)+'/slow') -TimeoutSeconds 1
            Assert (-not $result.Ok -and $result.Error -eq 'TimeoutException' -and $result.LatencyMs -ge 850 -and $result.LatencyMs -lt 2200)
        } finally { Stop-Job $job -ErrorAction SilentlyContinue; Remove-Job $job -Force -ErrorAction SilentlyContinue }
    }
    Test 'live PS5.1 sampling, redaction and outage detection' {
        $server=$null; $saved=@{}
        foreach($entry in Get-ChildItem Env:DCS_*){$saved[$entry.Name]=$entry.Value;[Environment]::SetEnvironmentVariable($entry.Name,$null)}
        try {
            $env:DCS_ADMIN_TOKEN='monitor-test-'+[guid]::NewGuid().ToString('N'); $env:DCS_MONITOR_TOKEN=$env:DCS_ADMIN_TOKEN
            $snapshots=Join-Path $directory 'live-snapshots'
            $server=Start-Process -FilePath $ServerExecutable -ArgumentList @('--listen',('127.0.0.1:'+ $Port),'--data-dir',('"'+(Join-Path $root 'data')+'"'),'--snapshot-root',('"'+$snapshots+'"'),'--refresh-seconds','0') -WorkingDirectory $root -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $directory 'server.log') -RedirectStandardError (Join-Path $directory 'server.err.log')
            $ready=$false
            for ($i=0;$i -lt 50;$i++) { $health=Invoke-DcsMonitorRequest -Uri ('http://127.0.0.1:'+ $Port +'/health/ready') -Token $env:DCS_ADMIN_TOKEN; if ($health.Ok) { $ready=$true; break }; Start-Sleep -Milliseconds 100 }
            Assert $ready
            $denied=Invoke-DcsMonitorRequest -Uri ('http://127.0.0.1:'+ $Port +'/health/cache') -Token 'invalid-monitor-test-token'
            Assert (-not $denied.Ok -and $denied.StatusCode -eq 401) 'Denied metrics must be recorded as unavailable, never healthy.'
            $probe=Join-Path $directory 'probe.json'; '{"operations":[{"operation":"wealth_clients_exists","account_number":9223372036854775807}]}'|Set-Content -LiteralPath $probe
            $output=Join-Path $directory 'live'
            $policyFile=Join-Path $directory 'live-policy.json'
            @{MaxCommitFraction=0;MinAvailablePhysicalBytes=0;MinDiskFreeBytes=0;MaxPrivateBytes=0;MaxPrivateGrowthBytesPerMinute=0}|ConvertTo-Json|Set-Content -LiteralPath $policyFile
            & powershell.exe -NoProfile -File (Join-Path $PSScriptRoot 'monitor-cache.ps1') -Endpoint ('http://127.0.0.1:'+ $Port +'/') -ProcessId $server.Id -SnapshotRoot $snapshots -LookupProbeFile $probe -PolicyFile $policyFile -OutputDirectory $output -MaxSamples 3 -IntervalSeconds 0.1
            Assert ($LASTEXITCODE -eq 0) 'Healthy monitor must exit0.'
            $records=@(Get-Content -LiteralPath (Join-Path $output 'samples.jsonl')|ForEach-Object { $_|ConvertFrom-Json })
            Assert ($records.Count -eq 3 -and $records[-1].Coverage.Process -and $records[-1].Coverage.LookupCounters -and $records[-1].Coverage.SnapshotDisk)
            Assert (-not $records[-1].LookupFailed -and $null -ne $records[-1].LookupLatencyMs)
            Assert $records[-1].LookupHistogramAvailable 'Current fixture must expose bounded lookup histograms.'
            Stop-Process -Id $server.Id; $server.WaitForExit()
            $down=Join-Path $directory 'down'
            & powershell.exe -NoProfile -File (Join-Path $PSScriptRoot 'monitor-cache.ps1') -Endpoint ('http://127.0.0.1:'+ $Port +'/') -ProcessId $server.Id -OutputDirectory $down -MaxSamples 3 -IntervalSeconds 0.1 -RequestTimeoutSeconds 1
            Assert ($LASTEXITCODE -eq 2) 'Persistent outage must exit2.'
            $events=@(Get-Content -LiteralPath (Join-Path $down 'events.jsonl')|ForEach-Object { $_|ConvertFrom-Json }); Assert ($events.Rule -contains 'service_unavailable')
            foreach ($file in Get-ChildItem -LiteralPath $output,$down -File) {
                if ($file.Extension -in @('.jsonl','.csv')) { $content=Get-Content -LiteralPath $file.FullName -Raw; Assert (-not $content.Contains($env:DCS_MONITOR_TOKEN)); Assert (-not $content.Contains('9223372036854775807')) }
            }
        } finally {
            if ($server -and -not $server.HasExited) { Stop-Process -Id $server.Id; $server.WaitForExit() }
            foreach($entry in Get-ChildItem Env:DCS_*){[Environment]::SetEnvironmentVariable($entry.Name,$null)}
            foreach ($name in $saved.Keys) { [Environment]::SetEnvironmentVariable($name,$saved[$name]) }
        }
    }
}
$result=@{PowerShellVersion=$PSVersionTable.PSVersion.ToString();Passed=$passed;Failed=$failed;LiveIncluded=(-not $SkipLive);EvidenceDirectory=$directory;Utc=[DateTime]::UtcNow.ToString('o')}
$result|ConvertTo-Json|Set-Content -LiteralPath (Join-Path $directory 'result.json')
$result|ConvertTo-Json
if ($failed -gt 0) { exit 1 }; exit 0
