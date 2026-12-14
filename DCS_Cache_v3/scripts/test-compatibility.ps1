#requires -Version 5.1
param([ValidateSet('net8.0','net10.0')][string]$Framework='net10.0',[int]$Port=17257)
$ErrorActionPreference='Stop';$root=Split-Path -Parent $PSScriptRoot
$directory=Join-Path $root ('.local/compatibility-'+[guid]::NewGuid().ToString('N'));[void](New-Item -ItemType Directory -Path $directory)
$resolver=$env:MSBuildEnableWorkloadResolver;$env:MSBuildEnableWorkloadResolver='false';$child=$null;$passed=$false
$saved=@{};foreach($entry in Get-ChildItem Env:DCS_*){$saved[$entry.Name]=$entry.Value;[Environment]::SetEnvironmentVariable($entry.Name,$null)}
function RunClient([string]$Binding,[string]$Phase){
    $output=Join-Path $directory ($Binding+'-'+$Phase)
    dotnet run --project (Join-Path $root 'tests/compat-sdk/CompatSdk.csproj') -c Release --framework $Framework "-p:TargetFramework=$Framework" "-p:GeneratedContracts=$(Join-Path $directory ($Binding+'.cs'))" "-p:BaseIntermediateOutputPath=$output/obj/" "-p:OutputPath=$output/bin/" -- ('http://127.0.0.1:'+$Port+'/') $snapshots $Phase
    if($LASTEXITCODE -ne 0){throw 'Cross-version SDK fixture failed.'}
}
function StartServer([string]$Executable,[string]$Phase){
    $script:child=Start-Process -FilePath $Executable -ArgumentList @('--config-file',('"'+$config+'"')) -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $directory ($Phase+'.out')) -RedirectStandardError (Join-Path $directory ($Phase+'.err'))
    for($i=0;$i -lt 100;$i++){if($script:child.HasExited){throw 'Compatibility service exited.'};try{$status=Invoke-RestMethod ('http://127.0.0.1:'+$Port+'/health/ready') -Headers @{Authorization='Bearer compat-fixture'} -TimeoutSec 1;if($status.read_ready){return}}catch{};Start-Sleep -Milliseconds 100};throw 'Compatibility fixture not ready.'
}
Push-Location $root
try{
    cargo build --offline --bin dcs-cache-service --bin contract-gen;if($LASTEXITCODE -ne 0){throw 'Baseline service build failed.'}
    cargo run --offline --bin contract-gen -- --csharp contracts/datasets.json (Join-Path $directory 'old.cs');if($LASTEXITCODE -ne 0){throw 'Old binding generation failed.'}
    cargo run --offline --bin contract-gen -- --csharp contracts/compatibility/original-v2.json (Join-Path $directory 'new.cs');if($LASTEXITCODE -ne 0){throw 'New binding generation failed.'}
    $fixture=Join-Path $directory 'service-source';[void](New-Item -ItemType Directory -Path $fixture)
    foreach($name in @('src','codegen')){Copy-Item -LiteralPath (Join-Path $root $name) -Destination $fixture -Recurse}
    foreach($name in @('build.rs','Cargo.lock')){Copy-Item -LiteralPath (Join-Path $root $name) -Destination $fixture}
    [void](New-Item -ItemType Directory -Path (Join-Path $fixture 'contracts'));Copy-Item -LiteralPath (Join-Path $root 'contracts/compatibility/original-v2.json') -Destination (Join-Path $fixture 'contracts/datasets.json')
    [void](New-Item -ItemType Directory -Path (Join-Path $fixture 'web'));Copy-Item -LiteralPath (Join-Path $root 'web/dist') -Destination (Join-Path $fixture 'web') -Recurse
    $manifest=[IO.File]::ReadAllText((Join-Path $root 'Cargo.toml')).Replace('name = "dcs-cache-service"','name = "dcs-cache-compat-fixture"').Replace('default-run = "dcs-cache-service"',('default-run = "compat-cache-service"'+[Environment]::NewLine+'autobins = false'))
    $manifest+=[Environment]::NewLine+"[lib]`nname = `"dcs_cache_service`"`npath = `"src/lib.rs`"`n[[bin]]`nname = `"compat-cache-service`"`npath = `"src/main.rs`"`n"
    [IO.File]::WriteAllText((Join-Path $fixture 'Cargo.toml'),$manifest,[Text.UTF8Encoding]::new($false))
    cargo build --offline --manifest-path (Join-Path $fixture 'Cargo.toml') --bin compat-cache-service --target-dir (Join-Path $root 'target');if($LASTEXITCODE -ne 0){throw 'Version2 service build failed.'}
    $auth=Join-Path $directory 'auth.json';$sha=[Security.Cryptography.SHA256]::Create();try{$hash=([BitConverter]::ToString($sha.ComputeHash([Text.Encoding]::UTF8.GetBytes('compat-fixture')))).Replace('-','').ToLowerInvariant()}finally{$sha.Dispose()}
    [IO.File]::WriteAllText($auth,('[{"subject":"compat","token_sha256":"'+$hash+'","roles":["administrator"],"datasets":[1,2,3]}]'))
    $data=Join-Path $directory 'data';Copy-Item -LiteralPath (Join-Path $root 'data') -Destination $data -Recurse;[IO.File]::WriteAllText((Join-Path $data 'audit_accounts.json'),'[123]')
    $snapshots=Join-Path $directory 'snapshots';$config=Join-Path $directory 'service.json';$profile=@{format_version=1;ignore_environment=$true;listen=('127.0.0.1:'+$Port);data_dir=$data;snapshot_root=$snapshots;auth_file=$auth;refresh_seconds=0}
    [IO.File]::WriteAllText($config,($profile|ConvertTo-Json -Depth 6))
    StartServer (Join-Path $root 'target/debug/dcs-cache-service.exe') 'old-server'
    RunClient 'old' 'old-server';RunClient 'new' 'old-server'
    Stop-Process -Id $child.Id;$child.WaitForExit();$child=$null
    $rules=Get-Content -LiteralPath $auth -Raw|ConvertFrom-Json;$rules[0].datasets+=17;[IO.File]::WriteAllText($auth,(ConvertTo-Json -InputObject @($rules) -Depth 6))
    StartServer (Join-Path $root 'target/debug/compat-cache-service.exe') 'new-server'
    for($i=0;$i -lt 3;$i++){Invoke-RestMethod -Method Post -Uri ('http://127.0.0.1:'+$Port+'/v1/admin/reload') -Headers @{Authorization='Bearer compat-fixture'} -TimeoutSec 15|Out-Null}
    RunClient 'old' 'new-server';RunClient 'new' 'new-server'
    $cohort=Join-Path $snapshots 'fallback-schema-1.json';$held=$cohort+'.held';Move-Item -LiteralPath $cohort -Destination $held
    try{RunClient 'old' 'unsupported-local'}finally{Move-Item -LiteralPath $held -Destination $cohort}
    $passed=$true
}finally{
    if($child -and -not $child.HasExited){Stop-Process -Id $child.Id;$child.WaitForExit()}
    Pop-Location;$env:MSBuildEnableWorkloadResolver=$resolver
    foreach($entry in Get-ChildItem Env:DCS_*){[Environment]::SetEnvironmentVariable($entry.Name,$null)};foreach($name in $saved.Keys){[Environment]::SetEnvironmentVariable($name,$saved[$name])}
    @{Passed=$passed;Framework=$Framework;Utc=[DateTime]::UtcNow.ToString('o');Scope='Explicit schema1/schema2 compatible layouts, old/new contract SDK and service, mmap/JSON/binary/Auto, multiple swaps and unavailable local decoder'}|ConvertTo-Json|Set-Content -LiteralPath (Join-Path $directory 'result.json')
    Write-Output ('Evidence: '+$directory)
}
