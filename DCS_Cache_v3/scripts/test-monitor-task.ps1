#requires -Version 5.1
$ErrorActionPreference='Stop'
$root=Split-Path -Parent $PSScriptRoot
$id=[guid]::NewGuid().ToString('N')
$directory=Join-Path $root ('.local/monitor task test '+$id)
[void][IO.Directory]::CreateDirectory($directory)
$taskName='DcsMonitorTest-'+$id
$server=$null;$savedDcs=@{};foreach($entry in Get-ChildItem Env:DCS_*){$savedDcs[$entry.Name]=$entry.Value;[Environment]::SetEnvironmentVariable($entry.Name,$null)}
try {
    $env:DCS_SQL_CONNECTION=$null;$env:DCS_ADMIN_TOKEN='task-test-'+$id
    $secret=ConvertTo-SecureString $env:DCS_ADMIN_TOKEN -AsPlainText -Force
    $tokenFile=Join-Path $directory 'token.dpapi';$secret|ConvertFrom-SecureString|Set-Content -LiteralPath $tokenFile
    $snapshots=Join-Path $directory 'snapshots'
    # This test qualifies scheduling, paths and identity, not the host's load.
    $policyFile=Join-Path $directory 'schedule policy.json'
    @{MaxCommitFraction=0;MinAvailablePhysicalBytes=0;MinDiskFreeBytes=0;MaxPrivateBytes=0;MaxPrivateGrowthBytesPerMinute=0;MaxHealthLatencyMs=0}|ConvertTo-Json|Set-Content -LiteralPath $policyFile
    $server=Start-Process -FilePath (Join-Path $root 'target/debug/dcs-cache-service.exe') -ArgumentList @('--listen','127.0.0.1:17243','--data-dir',('"'+(Join-Path $root 'data')+'"'),'--snapshot-root',('"'+$snapshots+'"'),'--refresh-seconds','0') -WorkingDirectory $root -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $directory 'server.log') -RedirectStandardError (Join-Path $directory 'server.err.log')
    $ready=$false
    foreach ($attempt in 1..50) { try { $status=Invoke-RestMethod 'http://127.0.0.1:17243/health/ready' -Headers @{Authorization=('Bearer '+$env:DCS_ADMIN_TOKEN)} -TimeoutSec 1;if ($status.status -eq 'ready') { $ready=$true;break } } catch { Start-Sleep -Milliseconds 100 } }
    if (-not $ready) { throw 'Fixture service did not start.' }
    $started=Get-Date
    & (Join-Path $PSScriptRoot 'register-monitor-task.ps1') -TaskName $taskName -Endpoint 'http://127.0.0.1:17243/' -ProcessId $server.Id -SnapshotRoot $snapshots -TokenFile $tokenFile -PolicyFile $policyFile -OutputDirectory (Join-Path $directory 'monitor') -IntervalSeconds 1 -MaxSamples 3 -InteractiveCurrentUser -StartNow
    $watch=[Diagnostics.Stopwatch]::StartNew();$completed=$false
    while ($watch.Elapsed.TotalSeconds -lt 60) {
        $task=Get-ScheduledTask -TaskPath '\' -TaskName $taskName;$info=Get-ScheduledTaskInfo -TaskPath '\' -TaskName $taskName
        if ($info.LastRunTime -ge $started.AddSeconds(-2) -and $task.State -ne 'Running') { $completed=$true;break }
        Start-Sleep -Milliseconds 250
    }
    if (-not $completed -or $info.LastTaskResult -ne 0) { throw 'Scheduled monitor did not finish successfully.' }
    $samples=@(Get-Content -LiteralPath (Join-Path $directory 'monitor/samples.jsonl')|ForEach-Object { $_|ConvertFrom-Json })
    if ($samples.Count -ne 3 -or -not $samples[2].Coverage.Process -or $samples[2].ServiceUnavailable) { throw 'Scheduled samples were incomplete.' }
    @{Passed=$true;Identity=[Security.Principal.WindowsIdentity]::GetCurrent().Name;InteractiveOnly=$true;Samples=$samples.Count;PowerShellVersion=$PSVersionTable.PSVersion.ToString();Note='Development interactive identity only; LocalService/domain-account deployment qualification remains open.'}|ConvertTo-Json|Set-Content -LiteralPath (Join-Path $directory 'result.json')
    Write-Output ('PASS scheduled PS5.1 monitor; evidence: '+$directory)
} catch {
    @{Passed=$false;FailureKind=$_.Exception.GetType().Name;PowerShellVersion=$PSVersionTable.PSVersion.ToString();Note='Task deployment not accepted; preserve evidence.'}|ConvertTo-Json|Set-Content -LiteralPath (Join-Path $directory 'result.json')
    throw
} finally {
    & (Join-Path $PSScriptRoot 'remove-monitor-task.ps1') -TaskName $taskName
    if ($server -and -not $server.HasExited) { Stop-Process -Id $server.Id;$server.WaitForExit() }
    foreach($entry in Get-ChildItem Env:DCS_*){[Environment]::SetEnvironmentVariable($entry.Name,$null)}
    foreach($name in $savedDcs.Keys){[Environment]::SetEnvironmentVariable($name,$savedDcs[$name])}
}
