#requires -Version 5.1
param([switch]$WithService,[switch]$WithValues,[switch]$OnlySets,[ValidateSet('net8.0','net10.0')][string]$Framework='net10.0',[int]$Port=17248)
$ErrorActionPreference='Stop'
if($WithValues -and $OnlySets){throw 'Choose the extra-value or sets-only contract fixture.'}
$root=Split-Path -Parent $PSScriptRoot
$directory=Join-Path $root ('.local/registry-sdk-test-'+[guid]::NewGuid().ToString('N'))
[void](New-Item -ItemType Directory -Path $directory)
$source=Get-Content -LiteralPath (Join-Path $root 'contracts/datasets.json') -Raw | ConvertFrom-Json
$source.datasets+=@{id=17;name='blocked_accounts';schema_version=1;kind='int64_set';key='WealthClientsKey';value=$null}
$source.operations+=@{name='BlockedAccountsExists';wire_name='blocked_accounts_exists';dataset_id=17;fields=@(@{name='account_number';type='i64'})}
if($WithValues){
    $source.records+=@{name='AccountFlagsValue';fields=@(@{name='enabled';type='bool'},@{name='score';type='f64'},@{name='counter';type='u32'},@{name='session_guid';type='uuid'})}
    $source.datasets+=@{id=29;name='account_flags';schema_version=1;kind='fixed_map';key='WealthClientsKey';value='AccountFlagsValue'}
    foreach($action in @('Exists','Fetch')){$source.operations+=@{name=('AccountFlags'+$action);wire_name=('account_flags_'+$action.ToLowerInvariant());dataset_id=29;fields=@(@{name='account_number';type='i64'})}}
    $source.records+=@{name='WideValue';fields=@(0..79|ForEach-Object {@{name=('f'+$_);type='i64'}})}
    $source.datasets+=@{id=31;name='wide_rows';schema_version=1;kind='fixed_map';key='WealthClientsKey';value='WideValue'}
    foreach($action in @('Exists','Fetch')){$source.operations+=@{name=('WideRows'+$action);wire_name=('wide_rows_'+$action.ToLowerInvariant());dataset_id=31;fields=@(@{name='account_number';type='i64'})}}
}
if($OnlySets){
    $source.datasets=@($source.datasets|Where-Object {$_.kind -eq 'int64_set'})
    $ids=@($source.datasets|ForEach-Object {$_.id})
    $source.operations=@($source.operations|Where-Object {$ids -contains $_.dataset_id})
    $names=@($source.datasets|ForEach-Object {$_.key})
    $source.records=@($source.records|Where-Object {$names -contains $_.name})
}
$contract=Join-Path $directory 'contract.json';$generated=Join-Path $directory 'Contracts.g.cs'
[IO.File]::WriteAllText($contract,($source|ConvertTo-Json -Depth 32),[Text.UTF8Encoding]::new($false))
$resolver=$env:MSBuildEnableWorkloadResolver;$env:MSBuildEnableWorkloadResolver='false';$passed=$false;$process=$null
$saved=@{};foreach($entry in Get-ChildItem Env:DCS_*){$saved[$entry.Name]=$entry.Value;[Environment]::SetEnvironmentVariable($entry.Name,$null)}
Push-Location $root
try{
    cargo run --bin contract-gen -- --csharp $contract $generated
    if($LASTEXITCODE -ne 0){throw 'Fourth contract generation failed.'}
    $fixtureArguments=@((Join-Path $directory 'snapshots'))
    if($WithService){
        $fixture=Join-Path $directory 'service-source';[void](New-Item -ItemType Directory -Path $fixture)
        foreach($name in @('src','codegen')){Copy-Item -LiteralPath (Join-Path $root $name) -Destination $fixture -Recurse}
        foreach($name in @('build.rs','Cargo.lock')){Copy-Item -LiteralPath (Join-Path $root $name) -Destination $fixture}
        [void](New-Item -ItemType Directory -Path (Join-Path $fixture 'contracts'))
        Copy-Item -LiteralPath $contract -Destination (Join-Path $fixture 'contracts/datasets.json')
        [void](New-Item -ItemType Directory -Path (Join-Path $fixture 'web'))
        Copy-Item -LiteralPath (Join-Path $root 'web/dist') -Destination (Join-Path $fixture 'web') -Recurse
        $manifest=[IO.File]::ReadAllText((Join-Path $root 'Cargo.toml')).Replace('name = "dcs-cache-service"','name = "dcs-cache-registry-fixture"').Replace('default-run = "dcs-cache-service"',('default-run = "registry-cache-service"'+[Environment]::NewLine+'autobins = false'))
        $manifest+=[Environment]::NewLine+'[lib]'+[Environment]::NewLine+'name = "dcs_cache_service"'+[Environment]::NewLine+'path = "src/lib.rs"'+[Environment]::NewLine+'[[bin]]'+[Environment]::NewLine+'name = "registry-cache-service"'+[Environment]::NewLine+'path = "src/main.rs"'+[Environment]::NewLine
        [IO.File]::WriteAllText((Join-Path $fixture 'Cargo.toml'),$manifest,[Text.UTF8Encoding]::new($false))
        cargo build --offline --manifest-path (Join-Path $fixture 'Cargo.toml') --bin registry-cache-service --target-dir (Join-Path $root 'target')
        if($LASTEXITCODE -ne 0){throw 'Fourth contract service build failed.'}
        $data=Join-Path $directory 'data';Copy-Item -LiteralPath (Join-Path $root 'data') -Destination $data -Recurse
        $blocked=Join-Path $data 'blocked_accounts.json';[IO.File]::WriteAllText($blocked,'[99]',[Text.UTF8Encoding]::new($false))
        if($WithValues){[IO.File]::WriteAllText((Join-Path $data 'account_flags.json'),'[{"account_number":77,"value":{"enabled":true,"score":12.5,"counter":4294967295,"session_guid":"00112233-4455-6677-8899-aabbccddeeff"}}]',[Text.UTF8Encoding]::new($false))}
        if($WithValues){$wide=[ordered]@{};foreach($index in 0..79){$wide['f'+$index]=[long]::MinValue+$index};$row=@{account_number=88;value=$wide}|ConvertTo-Json -Depth 8 -Compress;[IO.File]::WriteAllText((Join-Path $data 'wide_rows.json'),('['+$row+']'),[Text.UTF8Encoding]::new($false))}
        $snapshots=Join-Path $directory 'service-snapshots';$endpoint='http://127.0.0.1:'+ $Port+'/'
        $env:DCS_ADMIN_TOKEN='fixture-admin-'+[guid]::NewGuid().ToString('N');$env:DCS_REGISTRY_TEST_TOKEN=$env:DCS_ADMIN_TOKEN
        $env:DCS_REGISTRY_READER_TOKEN='fixture-reader-'+[guid]::NewGuid().ToString('N')
        $sha=[Security.Cryptography.SHA256]::Create();try{$hash=([BitConverter]::ToString($sha.ComputeHash([Text.Encoding]::UTF8.GetBytes($env:DCS_REGISTRY_READER_TOKEN)))).Replace('-','').ToLowerInvariant()}finally{$sha.Dispose()}
        $env:DCS_AUTH_FILE=Join-Path $directory 'auth.json'
        $rule=@{subject='fourth-only';token_sha256=$hash;roles=@('reader');datasets=@(17)}|ConvertTo-Json -Depth 8 -Compress
        [IO.File]::WriteAllText($env:DCS_AUTH_FILE,('['+$rule+']'),[Text.UTF8Encoding]::new($false))
        $process=Start-Process -FilePath (Join-Path $root 'target/debug/registry-cache-service.exe') -ArgumentList @('--listen',('127.0.0.1:'+$Port),'--data-dir',('"'+$data+'"'),'--snapshot-root',('"'+$snapshots+'"'),'--refresh-seconds','0') -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $directory 'service.out') -RedirectStandardError (Join-Path $directory 'service.err')
        $ready=$false
        for($attempt=0;$attempt -lt 100;$attempt++){
            if($process.HasExited){throw 'Fourth service exited; inspect retained fixture logs.'}
            $expectedDatasets=if($OnlySets){2}elseif($WithValues){6}else{4}
            try{$health=Invoke-RestMethod -Uri ($endpoint+'health/ready') -Headers @{Authorization=('Bearer '+$env:DCS_ADMIN_TOKEN)} -TimeoutSec 1;if($health.status -eq 'ready' -and @($health.datasets).Count -eq $expectedDatasets){$ready=$true;break}}catch{}
            Start-Sleep -Milliseconds 100
        }
        if(-not $ready){throw 'Fourth service did not become ready.'}
        $fixtureArguments+=@($endpoint,$snapshots,$blocked)
    }
    $project=Join-Path $root 'tests/registry-sdk/RegistrySdk.csproj'
    $valueProperty=if($WithValues){'true'}else{'false'}
    $setsProperty=if($OnlySets){'true'}else{'false'}
    dotnet run --project $project -c Release --framework $Framework "-p:TargetFramework=$Framework" "-p:GeneratedContracts=$generated" "-p:ValueFixture=$valueProperty" "-p:OnlySets=$setsProperty" "-p:BaseIntermediateOutputPath=$directory/obj/" "-p:OutputPath=$directory/bin/" -- @fixtureArguments
    if($LASTEXITCODE -ne 0){throw 'Fourth SDK fixture failed.'}
    $passed=$true
}finally{
    if($process -and -not $process.HasExited){Stop-Process -Id $process.Id;$process.WaitForExit()}
    Pop-Location;$env:MSBuildEnableWorkloadResolver=$resolver
    foreach($entry in Get-ChildItem Env:DCS_*){[Environment]::SetEnvironmentVariable($entry.Name,$null)};foreach($name in $saved.Keys){[Environment]::SetEnvironmentVariable($name,$saved[$name])}
    [PSCustomObject]@{Passed=$passed;Framework=$Framework;LiveService=[bool]$WithService;AdditionalValue=[bool]$WithValues;OnlySets=[bool]$OnlySets;Scope='Generated noncontiguous sets and optional fixed-map value; SQL qualification uses test-sql-migrations.ps1';Utc=[DateTime]::UtcNow.ToString('o')}|ConvertTo-Json|Set-Content -LiteralPath (Join-Path $directory 'result.json') -Encoding UTF8
    Write-Output ('Evidence: '+$directory)
}
