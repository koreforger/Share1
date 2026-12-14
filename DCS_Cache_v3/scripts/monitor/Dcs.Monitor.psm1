# Windows PowerShell 5.1 / .NET Framework compatible. No mutation of the cache.
function Get-DcsMonitorPolicy {
    param([string]$Path)
    $policy = @{
        RaiseAfterSamples=3; ClearAfterSamples=3; ClearRatio=0.9
        MaxPrivateBytes=1073741824; MaxPrivateGrowthBytesPerMinute=67108864
        MinAvailablePhysicalBytes=1073741824; MaxCommitFraction=0.9
        MaxHealthLatencyMs=1000; MaxLookupLatencyMs=100; MaxLookupP99UpperBoundMs=0
        MaxSnapshotAgeSeconds=3600; MaxVerificationAgeSeconds=30; MaxObservedLagSeconds=60
        MinLookupOperationsPerSecond=0; MinDiskFreeBytes=2147483648
        MaxUnreferencedSnapshotBytes=1073741824; MaxPartialAgeSeconds=300; MaxBuildDurationSeconds=900
        GrowthWindowSeconds=300; GrowthMinimumSeconds=60
        LogMaxBytes=10485760; LogBackups=5; DatasetMaxAgeSeconds=@{}
    }
    if ($Path) {
        if ((Get-Item -LiteralPath $Path).Length -gt 65536) { throw 'Monitor policy exceeds 64 KiB.' }
        $custom = Get-Content -LiteralPath $Path -Raw | ConvertFrom-Json
        foreach ($property in $custom.PSObject.Properties) {
            if (-not $policy.ContainsKey($property.Name)) { throw ('Unknown monitor policy: '+$property.Name) }
            if ($property.Name -eq 'DatasetMaxAgeSeconds') {
                $ages=@{}
                foreach ($entry in $property.Value.PSObject.Properties) {
                    if ($entry.Name -notmatch '^\d+$' -or [double]$entry.Value -le 0) { throw 'Invalid dataset age policy.' }
                    $ages[$entry.Name]=[double]$entry.Value
                }
                $policy[$property.Name]=$ages
            } else { $policy[$property.Name]=$property.Value }
        }
    }
    foreach ($name in @($policy.Keys)) {
        if ($name -eq 'DatasetMaxAgeSeconds') { continue }
        $number=0.0
        $text=[Convert]::ToString($policy[$name],[Globalization.CultureInfo]::InvariantCulture)
        if ($null -eq $policy[$name] -or -not [double]::TryParse($text,[Globalization.NumberStyles]::Float,[Globalization.CultureInfo]::InvariantCulture,[ref]$number) -or [double]::IsNaN($number) -or [double]::IsInfinity($number) -or $number -lt 0) { throw ('Invalid numeric monitor policy: '+$name) }
    }
    foreach ($name in @('RaiseAfterSamples','ClearAfterSamples','LogBackups')) {
        if ([double]$policy[$name] -lt 1 -or [double]$policy[$name] -gt 100 -or [double]$policy[$name] -ne [int]$policy[$name]) { throw ('Policy must be an integer in 1..100: '+$name) }
    }
    if ($policy.ClearRatio -le 0 -or $policy.ClearRatio -ge 1 -or $policy.MaxCommitFraction -gt 1 -or $policy.MaxLookupP99UpperBoundMs -gt 30000 -or $policy.GrowthMinimumSeconds -lt 1 -or $policy.GrowthWindowSeconds -lt $policy.GrowthMinimumSeconds -or $policy.GrowthWindowSeconds -gt 86400 -or $policy.LogMaxBytes -lt 1024 -or $policy.LogMaxBytes -gt 1073741824) { throw 'Invalid monitor window, fraction or log bounds.' }
    return $policy
}

function Invoke-DcsMonitorRequest {
    param([uri]$Uri,[string]$Token,[int]$TimeoutSeconds=3,[string]$Body)
    $watch=[Diagnostics.Stopwatch]::StartNew(); $response=$null; $request=$null
    function Wait-ResponseTask($Task) {
        $remaining=[int][Math]::Max(1,$TimeoutSeconds*1000-$watch.Elapsed.TotalMilliseconds)
        if ($watch.Elapsed.TotalSeconds -ge $TimeoutSeconds -or -not $Task.Wait($remaining)) { $request.Abort(); throw [TimeoutException]::new('Monitor request deadline exceeded.') }
        return $Task.GetAwaiter().GetResult()
    }
    try {
        $request=[Net.HttpWebRequest]::Create($Uri)
        $request.Timeout=$TimeoutSeconds*1000; $request.ReadWriteTimeout=$TimeoutSeconds*1000
        $request.AllowAutoRedirect=$false; $request.MaximumResponseHeadersLength=64
        $request.Accept='application/json'; $request.UserAgent='DcsMonitor/1'
        if ($Token) { $request.Headers['Authorization']='Bearer '+$Token }
        if ($Body) {
            $request.Method='POST'; $request.ContentType='application/json'
            $bytes=[Text.Encoding]::UTF8.GetBytes($Body)
            if ($bytes.Length -gt 1048576) { throw 'Probe request exceeds limit.' }
            $request.ContentLength=$bytes.Length
            $stream=Wait-ResponseTask ($request.GetRequestStreamAsync()); try { $null=Wait-ResponseTask ($stream.WriteAsync($bytes,0,$bytes.Length)) } finally { $stream.Dispose() }
        }
        $response=Wait-ResponseTask ($request.GetResponseAsync())
        if ([int]$response.StatusCode -lt 200 -or [int]$response.StatusCode -ge 300 -or $response.ContentLength -gt 2097152) { throw 'Invalid or oversized monitor response.' }
        $reader=New-Object IO.StreamReader($response.GetResponseStream())
        try {
            $builder=New-Object Text.StringBuilder; $buffer=New-Object char[] 4096
            while (($count=Wait-ResponseTask ($reader.ReadAsync($buffer,0,$buffer.Length))) -gt 0) {
                if ($builder.Length+$count -gt 2097152 -or $watch.Elapsed.TotalSeconds -gt $TimeoutSeconds) { throw 'Monitor response limit exceeded.' }
                [void]$builder.Append($buffer,0,$count)
            }
            $text=$builder.ToString()
        } finally { $reader.Dispose() }
        return @{Ok=$true;Text=$text;StatusCode=[int]$response.StatusCode;LatencyMs=$watch.Elapsed.TotalMilliseconds;Error=$null}
    } catch {
        $code=$null
        $reason=$_.Exception.GetBaseException()
        if ($reason -is [Net.WebException] -and $reason.Response) { $code=[int]$reason.Response.StatusCode; $reason.Response.Dispose() }
        if ($request) { $request.Abort() }
        # Never log exception messages, request bodies, headers or response bodies.
        return @{Ok=$false;Text=$null;StatusCode=$code;LatencyMs=$watch.Elapsed.TotalMilliseconds;Error=$reason.GetType().Name}
    } finally { if ($response) { $response.Dispose() }; $watch.Stop() }
}

function Get-DcsProcessSample {
    param([int]$TargetProcessId)
    $process=$null
    try {
        $process=Get-Process -Id $TargetProcessId -ErrorAction Stop
        return @{ProcessAvailable=$true;ProcessId=$process.Id;ProcessIdentity=('{0}/{1}' -f $process.Id,$process.StartTime.ToUniversalTime().Ticks);PrivateBytes=$process.PrivateMemorySize64;WorkingSetBytes=$process.WorkingSet64;Handles=$process.HandleCount;Threads=$process.Threads.Count;CpuSeconds=$process.TotalProcessorTime.TotalSeconds;ProcessError=$null}
    } catch { return @{ProcessAvailable=$false;ProcessId=$TargetProcessId;ProcessIdentity=$null;PrivateBytes=$null;WorkingSetBytes=$null;Handles=$null;Threads=$null;CpuSeconds=$null;ProcessError=$_.Exception.GetType().Name} }
    finally { if ($process) { $process.Dispose() } }
}

function Get-DcsHostSample {
    $result=@{AvailablePhysicalBytes=$null;TotalPhysicalBytes=$null;CommitFraction=$null;PagesInputPerSecond=$null;HostMetricError=$null}
    try {
        $os=Get-CimInstance Win32_OperatingSystem -ErrorAction Stop
        $result.AvailablePhysicalBytes=[long]$os.FreePhysicalMemory*1024
        $result.TotalPhysicalBytes=[long]$os.TotalVisibleMemorySize*1024
        $memory=Get-CimInstance Win32_PerfFormattedData_PerfOS_Memory -ErrorAction Stop
        if ($memory.CommitLimit -gt 0) { $result.CommitFraction=[double]$memory.CommittedBytes/[double]$memory.CommitLimit }
        $result.PagesInputPerSecond=$memory.PagesInputPersec
    } catch { $result.HostMetricError=$_.Exception.GetType().Name }
    return $result
}

function Get-DcsSnapshotDiskSample {
    param([string]$Root)
    $result=@{DiskFreeBytes=$null;SnapshotFiles=0;SnapshotBytes=0L;UnreferencedSnapshotBytes=0L;OldestPartialAgeSeconds=0.0;SnapshotMetricError=$null}
    if (-not $Root) { return $result }
    try {
        $full=[IO.Path]::GetFullPath($Root)
        if (-not (Test-Path -LiteralPath $full -PathType Container)) { throw 'Snapshot root not found.' }
        $drive=New-Object IO.DriveInfo([IO.Path]::GetPathRoot($full)); $result.DiskFreeBytes=$drive.AvailableFreeSpace
        $protected=New-Object 'Collections.Generic.HashSet[string]' ([StringComparer]::OrdinalIgnoreCase)
        $cohorts=@(Get-ChildItem -LiteralPath $full -File -Filter 'fallback-schema-*.json' | Where-Object {$_.Name -match '^fallback-schema-([1-9][0-9]{0,4})\.json$' -and [int]$Matches[1] -le 65535})
        if($cohorts.Count -gt 512){throw 'Too many schema cohort manifests.'}
        foreach ($name in (@('active.json','previous.json','fallback.json')+@($cohorts|ForEach-Object {$_.Name}))) {
            $path=Join-Path $full $name
            if (Test-Path -LiteralPath $path) {
                if ((Get-Item -LiteralPath $path).Length -gt 1048576) { throw 'Manifest too large.' }
                # Permit the service's atomic manifest replacement while we read.
                $input=[IO.File]::Open($path,[IO.FileMode]::Open,[IO.FileAccess]::Read,([IO.FileShare]::ReadWrite -bor [IO.FileShare]::Delete))
                try { $reader=New-Object IO.StreamReader($input); try { $manifest=$reader.ReadToEnd()|ConvertFrom-Json } finally { $reader.Dispose() } } finally { $input.Dispose() }
                foreach ($entry in $manifest.snapshots) { if ($entry.file) { [void]$protected.Add([string]$entry.file) } }
            }
        }
        foreach ($file in Get-ChildItem -LiteralPath $full -File -ErrorAction Stop) {
            if ($file.Name -like '*.snapshot') {
                $result.SnapshotFiles++; $result.SnapshotBytes+=$file.Length
                if (-not $protected.Contains($file.Name)) { $result.UnreferencedSnapshotBytes+=$file.Length }
            } elseif ($file.Name -like '*.partial-*') {
                $result.OldestPartialAgeSeconds=[Math]::Max($result.OldestPartialAgeSeconds,([DateTime]::UtcNow-$file.LastWriteTimeUtc).TotalSeconds)
            }
        }
    } catch { $result.SnapshotMetricError=$_.Exception.GetType().Name }
    return $result
}

function Update-DcsMonitorRates {
    param([hashtable]$State,[hashtable]$Sample,[hashtable]$Policy)
    if (-not $State.Window) { $State.Window=New-Object Collections.Generic.List[object] }
    $window=$State.Window; $previous=$State.Previous; $changed=$null; $tick=$Sample.ElapsedSeconds
    if ($previous) {
        $duration=$tick-$previous.ElapsedSeconds
        if ($duration -gt 0 -and $Sample.Node -eq $previous.Node -and $null -ne $Sample.LookupOperationsTotal -and $null -ne $previous.LookupOperationsTotal -and $Sample.LookupOperationsTotal -ge $previous.LookupOperationsTotal) { $Sample.LookupOperationsPerSecond=($Sample.LookupOperationsTotal-$previous.LookupOperationsTotal)/$duration }
        if ($Sample.ProcessIdentity -and $Sample.ProcessIdentity -eq $previous.ProcessIdentity -and $duration -gt 0) {
            $Sample.CpuCorePercent=[Math]::Max(0,100*($Sample.CpuSeconds-$previous.CpuSeconds)/$duration)
            $Sample.CpuHostPercent=$Sample.CpuCorePercent/[Environment]::ProcessorCount
        } elseif ($previous.ProcessIdentity -and $Sample.ProcessIdentity) {
            $changed=@{Kind='process_changed';Utc=$Sample.Utc;PreviousIdentity=$previous.ProcessIdentity;CurrentIdentity=$Sample.ProcessIdentity}
            $window.Clear()
        } elseif (-not $Sample.ProcessIdentity) { $window.Clear() }
    }
    if ($Sample.ProcessIdentity -and $null -ne $Sample.PrivateBytes) {
        $window.Add(@{Seconds=$tick;Bytes=$Sample.PrivateBytes})
        while ($window.Count -gt 1 -and ($tick-$window[0].Seconds -gt $Policy.GrowthWindowSeconds -or $window.Count -gt 3600)) { $window.RemoveAt(0) }
        if ($tick-$window[0].Seconds -ge $Policy.GrowthMinimumSeconds) { $Sample.PrivateGrowthBytesPerMinute=60*($Sample.PrivateBytes-$window[0].Bytes)/($tick-$window[0].Seconds) }
    }
    $State.Previous=$Sample
    return $changed
}

function ConvertTo-DcsDatasetSample {
    param([Parameter(Mandatory=$true)]$Dataset)
    $age=$null; $sourceAge=$null
    if ($null -ne $Dataset.snapshot_age_ms) { $age=[double]$Dataset.snapshot_age_ms/1000 }
    if ($null -ne $Dataset.freshness.source_age_ms) { $sourceAge=[double]$Dataset.freshness.source_age_ms/1000 }
    $unavailable=$null
    if ($Dataset.availability -eq 'unavailable') { $unavailable=$true }
    elseif ($Dataset.availability -in @('available','disabled')) { $unavailable=$false }
    return @{Id=$Dataset.contract.id;Name=$Dataset.contract.name;Generation=$Dataset.generation;SnapshotAgeSeconds=$age;SourceAgeSeconds=$sourceAge;SnapshotBytes=$Dataset.snapshot_bytes;Enabled=$Dataset.enabled;Availability=$Dataset.availability;Unavailable=$unavailable}
}

function Update-DcsMonitorAlerts {
    param([hashtable]$State,[hashtable]$Sample,[hashtable]$Policy)
    $overflowLimit=0;if($Policy.MaxLookupP99UpperBoundMs -gt 0){$overflowLimit=0.5}
    $rules=@(
        @{Id='service_unavailable';Metric='ServiceUnavailable';Direction='high';Limit=0.5;Boolean=$true},
        @{Id='process_unavailable';Metric='ProcessUnavailable';Direction='high';Limit=0.5;Boolean=$true},
        @{Id='metadata_unverified';Metric='MetadataUnverified';Direction='high';Limit=0.5;Boolean=$true},
        @{Id='refresh_failed';Metric='RefreshFailed';Direction='high';Limit=0.5;Boolean=$true},
        @{Id='build_stuck';Metric='OldestActiveBuildSeconds';Direction='high';Limit=$Policy.MaxBuildDurationSeconds},
        @{Id='lookup_failed';Metric='LookupFailed';Direction='high';Limit=0.5;Boolean=$true},
        @{Id='disk_metrics_unavailable';Metric='DiskMetricsUnavailable';Direction='high';Limit=0.5;Boolean=$true},
        @{Id='host_metrics_unavailable';Metric='HostMetricsUnavailable';Direction='high';Limit=0.5;Boolean=$true},
        @{Id='counter_metrics_unavailable';Metric='CounterMetricsUnavailable';Direction='high';Limit=0.5;Boolean=$true},
        @{Id='private_memory';Metric='PrivateBytes';Direction='high';Limit=$Policy.MaxPrivateBytes},
        @{Id='private_growth';Metric='PrivateGrowthBytesPerMinute';Direction='high';Limit=$Policy.MaxPrivateGrowthBytesPerMinute},
        @{Id='available_memory';Metric='AvailablePhysicalBytes';Direction='low';Limit=$Policy.MinAvailablePhysicalBytes},
        @{Id='system_commit';Metric='CommitFraction';Direction='high';Limit=$Policy.MaxCommitFraction},
        @{Id='health_slow';Metric='HealthLatencyMs';Direction='high';Limit=$Policy.MaxHealthLatencyMs},
        @{Id='lookup_slow';Metric='LookupLatencyMs';Direction='high';Limit=$Policy.MaxLookupLatencyMs},
        @{Id='lookup_p99_slow';Metric='LookupP99UpperBoundMs';Direction='high';Limit=$Policy.MaxLookupP99UpperBoundMs},
        @{Id='lookup_p99_overflow';Metric='LookupP99Overflow';Direction='high';Limit=$overflowLimit;Boolean=$true},
        @{Id='lookup_rate';Metric='LookupOperationsPerSecond';Direction='low';Limit=$Policy.MinLookupOperationsPerSecond},
        @{Id='replication_lag';Metric='ObservedLagSeconds';Direction='high';Limit=$Policy.MaxObservedLagSeconds},
        @{Id='disk_free';Metric='DiskFreeBytes';Direction='low';Limit=$Policy.MinDiskFreeBytes},
        @{Id='retained_snapshots';Metric='UnreferencedSnapshotBytes';Direction='high';Limit=$Policy.MaxUnreferencedSnapshotBytes},
        @{Id='partial_download_age';Metric='OldestPartialAgeSeconds';Direction='high';Limit=$Policy.MaxPartialAgeSeconds}
    )
    foreach ($dataset in @($Sample.Datasets)) {
        if ($null -eq $dataset) { continue }
        $limit=$Policy.MaxSnapshotAgeSeconds; $key=[string]$dataset.Id
        if ($Policy.DatasetMaxAgeSeconds.ContainsKey($key)) { $limit=$Policy.DatasetMaxAgeSeconds[$key] }
        $rules+=@{Id=('dataset_age_'+$key);Metric=('DatasetAge_'+$key);Direction='high';Limit=$limit}
        $Sample['DatasetAge_'+$key]=$dataset.SnapshotAgeSeconds
        $rules+=@{Id=('dataset_unavailable_'+$key);Metric=('DatasetUnavailable_'+$key);Direction='high';Limit=0.5;Boolean=$true}
        $Sample['DatasetUnavailable_'+$key]=$dataset.Unavailable
    }
    $events=New-Object Collections.Generic.List[object]
    foreach ($rule in $rules) {
        if ([double]$rule.Limit -le 0) { continue }
        if (-not $State.ContainsKey($rule.Id)) { $State[$rule.Id]=@{Active=$false;Breaches=0;Recoveries=0} }
        $item=$State[$rule.Id]; $value=$Sample[$rule.Metric]
        if ($null -eq $value) { $item.Breaches=0; $item.Recoveries=0; continue } # Unknown is never a recovery.
        if ($rule.Direction -eq 'high') {
            $breach=[double]$value -gt [double]$rule.Limit
            $clear=[double]$value -le [double]$rule.Limit*[double]$Policy.ClearRatio
        } else {
            $breach=[double]$value -lt [double]$rule.Limit
            $clear=[double]$value -ge [double]$rule.Limit/[double]$Policy.ClearRatio
        }
        if ($rule.Boolean) { $clear=-not $breach }
        if (-not $item.Active) {
            if ($breach) { $item.Breaches++ } else { $item.Breaches=0 }
            if ($item.Breaches -ge $Policy.RaiseAfterSamples) {
                $item.Active=$true; $item.Recoveries=0
                $events.Add([pscustomobject]@{Kind='alert';Rule=$rule.Id;Metric=$rule.Metric;Value=$value;Limit=$rule.Limit;Utc=$Sample.Utc})
            }
        } else {
            if ($clear) { $item.Recoveries++ } else { $item.Recoveries=0 }
            if ($item.Recoveries -ge $Policy.ClearAfterSamples) {
                $item.Active=$false; $item.Breaches=0
                $events.Add([pscustomobject]@{Kind='recovery';Rule=$rule.Id;Metric=$rule.Metric;Value=$value;Limit=$rule.Limit;Utc=$Sample.Utc})
            }
        }
    }
    return $events.ToArray()
}

function Write-DcsMonitorLog {
    param([string]$Path,[string]$Line,[hashtable]$Policy,[string]$Header)
    $encoding=New-Object Text.UTF8Encoding($false)
    $lineBytes=$encoding.GetByteCount($Line)+[Environment]::NewLine.Length
    $headerBytes=0; if ($Header) { $headerBytes=$encoding.GetByteCount($Header)+[Environment]::NewLine.Length }
    if ($lineBytes+$headerBytes -gt $Policy.LogMaxBytes) { throw 'Single monitor log record exceeds log budget.' }
    $size=0L; if (Test-Path -LiteralPath $Path) { $size=(Get-Item -LiteralPath $Path).Length }
    $headerChanged=$false
    if($Header -and $size -gt 0){
        $reader=New-Object IO.StreamReader($Path)
        try{$headerChanged=$reader.ReadLine() -ne $Header}finally{$reader.Dispose()}
    }
    if ($headerChanged -or $size+$lineBytes -gt $Policy.LogMaxBytes) {
        # Only exact owned log filenames; never enumerate and delete a directory.
        $last=$Path+'.'+$Policy.LogBackups
        if (Test-Path -LiteralPath $last) { Remove-Item -LiteralPath $last -Force }
        for ($i=[int]$Policy.LogBackups-1;$i -ge 1;$i--) {
            $from=$Path+'.'+$i
            if (Test-Path -LiteralPath $from) { Move-Item -LiteralPath $from -Destination ($Path+'.'+($i+1)) -Force }
        }
        if (Test-Path -LiteralPath $Path) { Move-Item -LiteralPath $Path -Destination ($Path+'.1') -Force }
    }
    if ($Header -and (-not (Test-Path -LiteralPath $Path) -or (Get-Item -LiteralPath $Path).Length -eq 0)) { [IO.File]::AppendAllText($Path,$Header+[Environment]::NewLine,$encoding) }
    [IO.File]::AppendAllText($Path,$Line+[Environment]::NewLine,$encoding)
}

function Export-DcsMonitorIncident {
    param([string]$Directory,[object]$Events,[object[]]$RecentSamples,[hashtable]$Policy)
    $incident=[ordered]@{FormatVersion=1;CapturedUtc=[DateTime]::UtcNow.ToString('o');Events=@($Events);Policy=$Policy;Samples=@($RecentSamples);Note='Allow-listed operational counters only; no credentials, request bodies, values or raw server errors.'}
    $incident.Truncated=$false
    $line=$incident|ConvertTo-Json -Depth 12 -Compress
    while ([Text.Encoding]::UTF8.GetByteCount($line)+2 -gt $Policy.LogMaxBytes -and $incident.Samples.Count -gt 0) {
        $incident.Truncated=$true
        if ($incident.Samples.Count -eq 1) { $incident.Samples=@() } else { $incident.Samples=@($incident.Samples|Select-Object -Skip 1) }
        $line=$incident|ConvertTo-Json -Depth 12 -Compress
    }
    if ([Text.Encoding]::UTF8.GetByteCount($line)+2 -gt $Policy.LogMaxBytes) { $line=@{FormatVersion=1;CapturedUtc=$incident.CapturedUtc;Truncated=$true;Note='Incident exceeded configured record budget; inspect events and samples logs.'}|ConvertTo-Json -Compress }
    Write-DcsMonitorLog -Path (Join-Path $Directory 'incidents.jsonl') -Line $line -Policy $Policy
}

function Update-DcsLookupHistogram {
    param([hashtable]$State,[string]$Text,[hashtable]$Sample)
    $bounds=@('0.0001','0.0005','0.001','0.005','0.01','0.05','0.1','0.5','1','5','30','+Inf')
    $counts=@{};$start=$null
    $Sample.LookupP99UpperBoundMs=$null;$Sample.LookupP99Overflow=$null;$Sample.LookupHistogramRequests=$null;$Sample.LookupHistogramAvailable=$false
    foreach($line in ($Text -split [char]10)) {
        if($line -match '^dcs_process_start_time_seconds\s+([0-9.eE+-]+)\s*$'){$start=$Matches[1]}
        if($line -match '^dcs_http_request_duration_seconds_bucket\{route="lookup",le="([^"]+)"\}\s+(\d+)\s*$'){
            if($bounds -notcontains $Matches[1] -or $counts.ContainsKey($Matches[1])){$State.Clear();return}
            $count=0L;if(-not [long]::TryParse($Matches[2],[ref]$count)){$State.Clear();return}
            $counts[$Matches[1]]=$count
        }
    }
    if($counts.Count -ne $bounds.Count -or -not $start){$State.Clear();return}
    $previous=0L;foreach($bound in $bounds){if($counts[$bound] -lt $previous){$State.Clear();return};$previous=$counts[$bound]}
    $Sample.LookupHistogramAvailable=$true
    $old=$State.Previous;$State.Previous=@{Counts=$counts;Start=$start;Node=$Sample.Node}
    if(-not $old -or $old.Start -ne $start -or $old.Node -ne $Sample.Node){return}
    $delta=@{};$previous=0L
    foreach($bound in $bounds){
        $difference=$counts[$bound]-$old.Counts[$bound]
        if($difference -lt $previous){return}
        $delta[$bound]=$difference;$previous=$difference
    }
    $Sample.LookupHistogramRequests=$delta['+Inf']
    if($delta['+Inf'] -lt 100){return}
    $target=[Math]::Ceiling(0.99*$delta['+Inf'])
    foreach($bound in $bounds){
        if($delta[$bound] -ge $target){
            $Sample.LookupP99Overflow=$bound -eq '+Inf'
            if($bound -ne '+Inf'){$Sample.LookupP99UpperBoundMs=1000*[double]::Parse($bound,[Globalization.CultureInfo]::InvariantCulture)}
            return
        }
    }
}

function ConvertTo-DcsBuildSample {
    param($Build)
    $age=$null;$failed=$null
    if($null -ne $Build){
        $failed=$Build.state -in @('failed','failed-retrying')
        if($Build.datasets){foreach($row in $Build.datasets.PSObject.Properties){if($row.Value.state -in @('failed','failed-retrying')){$failed=$true}}}
        $raw=$Build.admission.oldest_active_build_ms
        if($null -ne $raw){$number=0.0;if([double]::TryParse([string]$raw,[Globalization.NumberStyles]::Float,[Globalization.CultureInfo]::InvariantCulture,[ref]$number) -and -not [double]::IsNaN($number) -and -not [double]::IsInfinity($number) -and $number -ge 0){$age=$number/1000}}
    }
    return @{OldestActiveBuildSeconds=$age;RefreshFailed=$failed}
}

Export-ModuleMember -Function ConvertTo-DcsBuildSample,Get-DcsMonitorPolicy,Invoke-DcsMonitorRequest,Get-DcsProcessSample,Get-DcsHostSample,Get-DcsSnapshotDiskSample,Update-DcsMonitorRates,Update-DcsMonitorAlerts,Write-DcsMonitorLog,Export-DcsMonitorIncident,Update-DcsLookupHistogram,ConvertTo-DcsDatasetSample
