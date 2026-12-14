#requires -Version 5.1
[CmdletBinding()]
param(
    [uri]$Endpoint='http://127.0.0.1:7196/',
    [int]$ProcessId=0,
    [string]$ServiceName,
    [string]$SnapshotRoot,
    [string]$PolicyFile,
    [string]$OutputDirectory=(Join-Path (Split-Path -Parent $PSScriptRoot) '.local/monitor'),
    [ValidateRange(0.1,3600)][double]$IntervalSeconds=5,
    [ValidateRange(1,30)][int]$RequestTimeoutSeconds=3,
    [ValidateRange(0,2147483647)][int]$MaxSamples=0,
    [string]$TokenFile,
    [string]$LookupProbeFile,
    [ValidatePattern('^DcsCacheMonitor([_.-][A-Za-z0-9_.-]{1,64})?$')][string]$EventLogSource
)
$ErrorActionPreference='Stop'
Import-Module (Join-Path $PSScriptRoot 'monitor/Dcs.Monitor.psm1') -Force
$exitCode=0; $ownership=$null
try {
    if (-not $Endpoint.IsAbsoluteUri -or $Endpoint.Scheme -notin @('http','https') -or $Endpoint.UserInfo -or $Endpoint.Query -or $Endpoint.Fragment) { throw 'Endpoint must be HTTP(S) without credentials, query or fragment.' }
    if ($ProcessId -lt 0 -or ($ProcessId -gt 0 -and $ServiceName) -or ($ServiceName -and $ServiceName -notmatch '^[A-Za-z0-9_.-]+$')) { throw 'Specify one valid ProcessId or ServiceName.' }
    $base=$Endpoint.AbsoluteUri.TrimEnd('/')+'/'
    $policy=Get-DcsMonitorPolicy -Path $PolicyFile
    if ($EventLogSource) {
        $source=[Microsoft.Win32.Registry]::LocalMachine.OpenSubKey('SYSTEM\CurrentControlSet\Services\EventLog\Application\'+$EventLogSource)
        if (-not $source) { throw 'Event source must be provisioned by the monitor installer.' };$source.Dispose()
    }
    [void][IO.Directory]::CreateDirectory([IO.Path]::GetFullPath($OutputDirectory))
    $OutputDirectory=[IO.Path]::GetFullPath($OutputDirectory)
    $ownership=[IO.File]::Open((Join-Path $OutputDirectory 'monitor.lock'),[IO.FileMode]::OpenOrCreate,[IO.FileAccess]::ReadWrite,[IO.FileShare]::None)
    $token=[Environment]::GetEnvironmentVariable('DCS_MONITOR_TOKEN')
    if ($TokenFile) { $secure=ConvertTo-SecureString ((Get-Content -LiteralPath $TokenFile -Raw).Trim()); $token=(New-Object Management.Automation.PSCredential('monitor',$secure)).GetNetworkCredential().Password }
    if ($token -and ($token.Contains("`r") -or $token.Contains("`n"))) { throw 'Invalid credential.' }
    # Explicit TLS1.2 support under .NET Framework, retaining normal trust/name validation.
    [Net.ServicePointManager]::SecurityProtocol=[Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12
    $probe=$null
    if ($LookupProbeFile) {
        if ((Get-Item -LiteralPath $LookupProbeFile).Length -gt 1048576) { throw 'Probe exceeds 1 MiB.' }
        $probe=Get-Content -LiteralPath $LookupProbeFile -Raw
        $parsed=$probe|ConvertFrom-Json
        if (@($parsed.operations).Count -lt 1 -or @($parsed.operations).Count -gt 1000) { throw 'Probe must contain 1..1000 operations.' }
    }
    $clock=[Diagnostics.Stopwatch]::StartNew(); $alerts=@{}; $rates=@{}; $lag=@{}; $histogram=@{}
    $history=New-Object Collections.Generic.List[object]
    $runId=[guid]::NewGuid().ToString('N')
    Write-DcsMonitorLog -Path (Join-Path $OutputDirectory 'events.jsonl') -Line (@{Kind='monitor_started';Utc=[DateTime]::UtcNow.ToString('o');RunId=$runId;PowerShellVersion=$PSVersionTable.PSVersion.ToString();EndpointHost=$Endpoint.Host;EndpointPort=$Endpoint.Port;EndpointScheme=$Endpoint.Scheme}|ConvertTo-Json -Compress) -Policy $policy
    $sampleNumber=0; $historyBytes=0L; $deliveryFailed=$false
    while ($MaxSamples -eq 0 -or $sampleNumber -lt $MaxSamples) {
        $tick=$clock.Elapsed.TotalSeconds
        $sample=@{RunId=$runId;Utc=[DateTime]::UtcNow.ToString('o');ElapsedSeconds=$tick;ServiceUnavailable=$true;HealthLatencyMs=$null;MetadataUnverified=$true;ProcessUnavailable=$null;ProcessAvailable=$false;PrivateBytes=$null;WorkingSetBytes=$null;CpuCorePercent=$null;CpuHostPercent=$null;PrivateGrowthBytesPerMinute=$null;LookupOperationsPerSecond=$null;LookupLatencyMs=$null;LookupFailed=$null;RefreshFailed=$null;ObservedLagSeconds=0.0;Datasets=@();HostScope='monitor-host';ProcessScope='configured-local-process';Errors=@()}
        $health=Invoke-DcsMonitorRequest -Uri ([uri]($base+'health/cache')) -Token $token -TimeoutSeconds $RequestTimeoutSeconds
        $sample.HealthResponseElapsedMs=$health.LatencyMs
        if ($health.Ok) {
            $sample.HealthLatencyMs=$health.LatencyMs
            try {
                $state=$health.Text|ConvertFrom-Json
                $sample.ServiceUnavailable=$state.status -ne 'ready'
                $sample.Node=$state.node; $sample.Mode=$state.mode; $sample.IsLeader=$state.is_leader; $sample.Epoch=$state.epoch; $sample.MutationAvailable=$state.mutation_available
                $sample.BuildState=$state.build.state; foreach($entry in (ConvertTo-DcsBuildSample $state.build).GetEnumerator()){$sample[$entry.Key]=$entry.Value}; $sample.LastErrorPresent=[bool]$state.last_error
                $sample.Datasets=@($state.datasets|ForEach-Object { ConvertTo-DcsDatasetSample $_ })
                $sample.NodeDegraded=$state.degraded
                $sample.UnavailableDatasetCount=@($sample.Datasets|Where-Object { $_.Unavailable -eq $true }).Count
            } catch { $sample.Errors+=@('health_json_invalid') }
        } else { $sample.Errors+=@('health_unavailable');$sample.HealthHttpStatus=$health.StatusCode }
        $catalogue=Invoke-DcsMonitorRequest -Uri ([uri]($base+'v1/catalogue')) -Token $token -TimeoutSeconds $RequestTimeoutSeconds
        if ($catalogue.Ok) {
            try {
                $head=$catalogue.Text|ConvertFrom-Json
                if ($null -eq $head.verification_age_ms -or $null -eq $head.verified) { throw 'Missing authority fields.' }
                $sample.VerificationAgeSeconds=[double]$head.verification_age_ms/1000
                $sample.MetadataUnverified=(-not $head.verified) -or ($policy.MaxVerificationAgeSeconds -gt 0 -and $sample.VerificationAgeSeconds -gt $policy.MaxVerificationAgeSeconds)
                foreach ($dataset in $sample.Datasets) {
                    $entry=@($head.datasets|Where-Object { $_.dataset_id -eq $dataset.Id })
                    if ($entry.Count -eq 1) {
                        $dataset.CommittedGeneration=$entry[0].generation
                        $dataset.BehindCommitted=[long]$dataset.Generation -lt [long]$entry[0].generation
                        $key=[string]$dataset.Id
                        if ($dataset.BehindCommitted) { if (-not $lag.ContainsKey($key)) { $lag[$key]=$tick }; $sample.ObservedLagSeconds=[Math]::Max($sample.ObservedLagSeconds,$tick-$lag[$key]) }
                        else { $lag.Remove($key) }
                    }
                }
            } catch { $sample.Errors+=@('catalogue_json_invalid') }
        } else { $sample.Errors+=@('catalogue_unavailable') }
        $metrics=Invoke-DcsMonitorRequest -Uri ([uri]($base+'metrics')) -Token $token -TimeoutSeconds $RequestTimeoutSeconds
        if ($metrics.Ok) {
            Update-DcsLookupHistogram -State $histogram -Text $metrics.Text -Sample $sample
            foreach ($line in ($metrics.Text -split "`n")) {
                if ($line -match '^dcs_lookups_total\s+(\d+)\s*$') { $sample.LookupOperationsTotal=[long]$Matches[1] }
                if ($line -match '^dcs_lookup_errors_total\s+(\d+)\s*$') { $sample.LookupErrorsTotal=[long]$Matches[1] }
            }
        } else { $histogram.Clear();$sample.Errors+=@('lookup_counters_unavailable') }
        if ($probe) {
            $lookup=Invoke-DcsMonitorRequest -Uri ([uri]($base+'v1/lookups')) -Token $token -TimeoutSeconds $RequestTimeoutSeconds -Body $probe
            $sample.LookupLatencyMs=$lookup.LatencyMs; $sample.LookupFailed=-not $lookup.Ok
            if ($lookup.Ok) {
                try { $answer=$lookup.Text|ConvertFrom-Json; $sample.LookupFailed=(@($answer.results).Count -ne @($parsed.operations).Count) -or @($answer.results|Where-Object { $_.status -notin @('found','not_found') }).Count -gt 0 }
                catch { $sample.LookupFailed=$true }
            }
        }
        $target=$ProcessId
        if ($ServiceName) {
            try { $service=Get-CimInstance Win32_Service -Filter ("Name='{0}'" -f $ServiceName) -ErrorAction Stop; $target=[int]$service.ProcessId }
            catch { $target=0; $sample.Errors+=@('service_identity_unavailable') }
        }
        if ($ProcessId -gt 0 -or $ServiceName) {
            foreach ($entry in (Get-DcsProcessSample -TargetProcessId $target).GetEnumerator()) { $sample[$entry.Key]=$entry.Value }
            $sample.ProcessUnavailable=-not $sample.ProcessAvailable
        }
        foreach ($entry in (Get-DcsHostSample).GetEnumerator()) { $sample[$entry.Key]=$entry.Value }
        foreach ($entry in (Get-DcsSnapshotDiskSample -Root $SnapshotRoot).GetEnumerator()) { $sample[$entry.Key]=$entry.Value }
        $sample.HostMetricsUnavailable=($null -eq $sample.AvailablePhysicalBytes) -or ($null -eq $sample.CommitFraction)
        $sample.DiskMetricsUnavailable=[bool]$SnapshotRoot -and [bool]$sample.SnapshotMetricError
        $sample.CounterMetricsUnavailable=$null -eq $sample.LookupOperationsTotal
        $processChanged=Update-DcsMonitorRates -State $rates -Sample $sample -Policy $policy
        if ($processChanged) { Write-DcsMonitorLog -Path (Join-Path $OutputDirectory 'events.jsonl') -Line ($processChanged|ConvertTo-Json -Compress) -Policy $policy }
        $events=@(Update-DcsMonitorAlerts -State $alerts -Sample $sample -Policy $policy)
        $sample.ActiveAlerts=@($alerts.Keys|Where-Object { $alerts[$_].Active }|Sort-Object)
        $sample.Coverage=@{Process=[bool]$sample.ProcessAvailable;HostMemory=$null -ne $sample.AvailablePhysicalBytes;SystemCommit=$null -ne $sample.CommitFraction;SnapshotDisk=[bool]$SnapshotRoot -and -not $sample.SnapshotMetricError;LookupProbe=[bool]$probe;LookupCounters=$null -ne $sample.LookupOperationsTotal}
        $sample.Coverage.LookupHistogram=[bool]$sample.LookupHistogramAvailable
        $record=[pscustomobject]$sample
        $sampleJson=$record|ConvertTo-Json -Depth 8 -Compress
        Write-DcsMonitorLog -Path (Join-Path $OutputDirectory 'samples.jsonl') -Line $sampleJson -Policy $policy
        $csv=[pscustomobject][ordered]@{Utc=$sample.Utc;ServiceUnavailable=$sample.ServiceUnavailable;PrivateBytes=$sample.PrivateBytes;WorkingSetBytes=$sample.WorkingSetBytes;PrivateGrowthBytesPerMinute=$sample.PrivateGrowthBytesPerMinute;OldestActiveBuildSeconds=$sample.OldestActiveBuildSeconds;CpuCorePercent=$sample.CpuCorePercent;Handles=$sample.Handles;Threads=$sample.Threads;AvailablePhysicalBytes=$sample.AvailablePhysicalBytes;CommitFraction=$sample.CommitFraction;HealthLatencyMs=$sample.HealthLatencyMs;LookupLatencyMs=$sample.LookupLatencyMs;LookupOperationsPerSecond=$sample.LookupOperationsPerSecond;ObservedLagSeconds=$sample.ObservedLagSeconds;DiskFreeBytes=$sample.DiskFreeBytes;ActiveAlerts=($sample.ActiveAlerts -join ';')}
        foreach($field in @('LookupP99UpperBoundMs','LookupP99Overflow','LookupHistogramRequests')){$csv|Add-Member -NotePropertyName $field -NotePropertyValue $sample[$field]}
        $csvLines=@($csv|ConvertTo-Csv -NoTypeInformation)
        Write-DcsMonitorLog -Path (Join-Path $OutputDirectory 'samples.csv') -Line $csvLines[1] -Header $csvLines[0] -Policy $policy
        $history.Add(@{Record=$record;Bytes=[Text.Encoding]::UTF8.GetByteCount($sampleJson)}); $historyBytes+=$history[$history.Count-1].Bytes
        while ($history.Count -gt 0 -and ($history.Count -gt 120 -or $historyBytes -gt 1048576)) { $historyBytes-=$history[0].Bytes; $history.RemoveAt(0) }
        foreach ($event in $events) {
            Write-DcsMonitorLog -Path (Join-Path $OutputDirectory 'events.jsonl') -Line ($event|ConvertTo-Json -Compress) -Policy $policy
            Write-Output ($event|ConvertTo-Json -Compress)
            if ($EventLogSource) {
                try {
                    $eventId=4001; $entryType='Warning'
                    if ($event.Kind -eq 'recovery') { $eventId=4002;$entryType='Information' }
                    Write-EventLog -LogName Application -Source $EventLogSource -EventId $eventId -EntryType $entryType -Message ($event|ConvertTo-Json -Compress) -ErrorAction Stop
                } catch {
                    $deliveryFailed=$true
                    Write-DcsMonitorLog -Path (Join-Path $OutputDirectory 'events.jsonl') -Line (@{Kind='alert_delivery_failed';Utc=$sample.Utc;Source=$EventLogSource;FailureKind=$_.Exception.GetType().Name}|ConvertTo-Json -Compress) -Policy $policy
                }
            }
        }
        if (@($events|Where-Object { $_.Kind -eq 'alert' }).Count -gt 0) { Export-DcsMonitorIncident -Directory $OutputDirectory -Events $events -RecentSamples @($history|ForEach-Object { $_.Record }) -Policy $policy }
        $sampleNumber++
        if ($MaxSamples -gt 0 -and $sampleNumber -ge $MaxSamples) { break }
        $remaining=$IntervalSeconds-($clock.Elapsed.TotalSeconds-$tick)
        if ($remaining -gt 0) { Start-Sleep -Milliseconds ([int][Math]::Ceiling($remaining*1000)) }
    }
    if (@($alerts.Keys|Where-Object { $alerts[$_].Active }).Count -gt 0) { $exitCode=2 }
    if ($deliveryFailed) { $exitCode=1 }
} catch {
    # Avoid exception content accidentally revealing credentials or probe data.
    Write-Error ('Monitor stopped: '+$_.Exception.GetType().Name) -ErrorAction Continue
    $exitCode=1
} finally { if ($ownership) { $ownership.Dispose() }; $token=$null; $probe=$null }
exit $exitCode
