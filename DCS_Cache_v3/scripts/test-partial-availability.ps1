#requires -Version 5.1
[CmdletBinding()]
param([string]$ServerExecutable,[ValidateSet('net8.0','net10.0')][string]$Framework='net10.0',[int]$Port=17251)
$ErrorActionPreference='Stop'
$root=Split-Path -Parent $PSScriptRoot
if(-not $ServerExecutable){$ServerExecutable=Join-Path $root 'target/debug/dcs-cache-service.exe'}
$directory=Join-Path $root ('.local/partial-availability-test-'+[guid]::NewGuid().ToString('N'))
[void](New-Item -ItemType Directory -Path $directory)
$resolver=$env:MSBuildEnableWorkloadResolver;$env:MSBuildEnableWorkloadResolver='false'
$passed=$false;$child=$null;$phases=New-Object 'System.Collections.Generic.List[object]'
try{
    foreach($required in @($false,$true)){
        $name=if($required){'required'}else{'optional'}
        $phase=Join-Path $directory $name;[void](New-Item -ItemType Directory -Path $phase)
        $data=Join-Path $phase 'data';[void](New-Item -ItemType Directory -Path $data)
        foreach($source in @('geo_locations.json','payment_frequency.json')){Copy-Item -LiteralPath (Join-Path $root ('data/'+$source)) -Destination $data}
        $auth=Join-Path $phase 'auth.json'
        $sha=[Security.Cryptography.SHA256]::Create();try{$hash=([BitConverter]::ToString($sha.ComputeHash([Text.Encoding]::UTF8.GetBytes('partial-fixture-only')))).Replace('-','').ToLowerInvariant()}finally{$sha.Dispose()}
        $rule=@{subject='partial-fixture';token_sha256=$hash;roles=@('administrator');datasets=@(1,2,3)}|ConvertTo-Json -Depth 5 -Compress
        [IO.File]::WriteAllText($auth,('['+$rule+']'),[Text.UTF8Encoding]::new($false))
        $snapshots=Join-Path $phase 'snapshots';$config=Join-Path $phase 'service.json'
        $profile=@{format_version=1;ignore_environment=$true;listen=('127.0.0.1:'+$Port);data_dir=$data;snapshot_root=$snapshots;auth_file=$auth;refresh_seconds=0;runtime_policy=@{metadata_poll_seconds=1;retry_min_seconds=1;dataset_overrides=@{'1'=@{readiness_required=$required}}}}
        [IO.File]::WriteAllText($config,($profile|ConvertTo-Json -Depth 8),[Text.UTF8Encoding]::new($false))
        $child=Start-Process -FilePath $ServerExecutable -ArgumentList @('--config-file',('"'+$config+'"')) -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $phase 'service.out') -RedirectStandardError (Join-Path $phase 'service.err')
        $endpoint='http://127.0.0.1:'+$Port+'/'
        $headers=@{Authorization='Bearer partial-fixture-only'};$started=$false
        for($attempt=0;$attempt -lt 100;$attempt++){
            if($child.HasExited){throw 'Partial service exited; inspect retained logs.'}
            try{$status=Invoke-RestMethod -Uri ($endpoint+'v1/datasets') -Headers $headers -TimeoutSec 1;$started=$true;break}catch{}
            Start-Sleep -Milliseconds 100
        }
        if(-not $started){throw 'Partial service did not expose diagnostics.'}
        if([bool]$status.read_ready -eq $required -or $status.datasets[0].availability -ne 'unavailable'){throw 'Unexpected partial readiness state.'}
        $readyResponse=$null
        try{$readyResponse=Invoke-WebRequest -UseBasicParsing -Uri ($endpoint+'health/ready') -Headers $headers -TimeoutSec 2;$readyCode=[int]$readyResponse.StatusCode}catch{if(-not $_.Exception.Response){throw};$readyCode=[int]$_.Exception.Response.StatusCode}
        if($readyCode -ne $(if($required){503}else{200})){throw 'Readiness HTTP status is incorrect.'}
        Write-Output ('PASS '+$name+' readiness '+$readyCode+' with healthy datasets available')
        dotnet run --project (Join-Path $root 'tests/partial-sdk/PartialSdk.csproj') -c Release --framework $Framework "-p:TargetFramework=$Framework" -- $endpoint $snapshots $data (Join-Path $phase 'sdk-result.json') partial-fixture-only
        if($LASTEXITCODE -ne 0){throw 'Partial transport SDK checks failed.'}
        $status=Invoke-RestMethod -Uri ($endpoint+'health/ready') -Headers $headers -TimeoutSec 2
        if(-not $status.read_ready -or $status.datasets[0].availability -ne 'available'){throw 'Required dataset did not recover readiness.'}
        $phases.Add([PSCustomObject]@{Name=$name;InitialReadyCode=$readyCode;Recovered=$true;SdkResult=(Join-Path $phase 'sdk-result.json')})
        if(-not $child.HasExited){Stop-Process -Id $child.Id;$child.WaitForExit()};$child=$null
    }
    $passed=$true
}finally{
    if($child -and -not $child.HasExited){Stop-Process -Id $child.Id;$child.WaitForExit()}
    $env:MSBuildEnableWorkloadResolver=$resolver
    [PSCustomObject]@{Passed=$passed;Framework=$Framework;Phases=@($phases.ToArray());Scope='Native file-mode required/optional startup, mmap/JSON/binary/Auto recovery; SQL partial publication remains separate';Utc=[DateTime]::UtcNow.ToString('o')}|ConvertTo-Json -Depth 6|Set-Content -LiteralPath (Join-Path $directory 'result.json') -Encoding UTF8
    Write-Output ('Evidence: '+$directory)
}
