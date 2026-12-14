#requires -Version 5.1
param([ValidateSet('net8.0','net10.0')][string]$Framework='net10.0',[int]$Port=17256)
$ErrorActionPreference='Stop';$root=Split-Path -Parent $PSScriptRoot
$directory=Join-Path $root ('.local/schema-sdk-'+[guid]::NewGuid().ToString('N'));[void](New-Item -ItemType Directory -Path $directory)
$contract=Get-Content -LiteralPath (Join-Path $root 'contracts/datasets.json') -Raw|ConvertFrom-Json
$fields=@();foreach($pair in @(@('signed32','i32'),@('signed64','i64'),@('unsigned32','u32'),@('score','f64'),@('enabled','bool'),@('session_guid','uuid'))){$fields+=@{name=$pair[0];type=$pair[1];nullable=$true}}
$fields+=@{name='required_marker';type='i32'}
$contract.records+=@{name='NullableValue';fields=$fields}
$contract.datasets+=@{id=47;name='nullable_profiles';schema_version=1;kind='fixed_map';key='WealthClientsKey';value='NullableValue'}
$contract.records+=@{name='GuidSubjectKey';fields=@(@{name='client_id';type='uuid'})}
$contract.datasets+=@{id=41;name='guid_subjects';schema_version=1;kind='guid_set';key='GuidSubjectKey';value=$null}
$contract.operations+=@{name='GuidSubjectsExists';wire_name='guid_subjects_exists';dataset_id=41;fields=@(@{name='client_id';type='uuid'})}
$contract.records+=@{name='StringSubjectKey';fields=@(@{name='label';type='string';encoding='utf8_trim_white_space_v1'})}
$contract.datasets+=@{id=59;name='string_subjects';schema_version=1;kind='string_set';key='StringSubjectKey';value=$null}
$contract.operations+=@{name='StringSubjectsExists';wire_name='string_subjects_exists';dataset_id=59;fields=@(@{name='label';type='string'})}
foreach($action in @('Exists','Fetch')){$contract.operations+=@{name=('NullableProfiles'+$action);wire_name=('nullable_profiles_'+$action.ToLowerInvariant());dataset_id=47;fields=@(@{name='account_number';type='i64'})}}
$inputFile=Join-Path $directory 'contract.json';[IO.File]::WriteAllText($inputFile,($contract|ConvertTo-Json -Depth 25),[Text.UTF8Encoding]::new($false))
$saved=@{};foreach($entry in Get-ChildItem Env:DCS_*){$saved[$entry.Name]=$entry.Value;[Environment]::SetEnvironmentVariable($entry.Name,$null)}
$resolver=$env:MSBuildEnableWorkloadResolver;$env:MSBuildEnableWorkloadResolver='false';$child=$null;$passed=$false
Push-Location $root
try{
    $generated=Join-Path $directory 'Contracts.g.cs';$metadata=Join-Path $directory 'schema.json'
    cargo run --offline --bin contract-gen -- --csharp $inputFile $generated;if($LASTEXITCODE -ne 0){throw 'Schema C# generation failed.'}
    cargo run --offline --bin contract-gen -- --metadata $inputFile $metadata;if($LASTEXITCODE -ne 0){throw 'Schema metadata generation failed.'}
    $fixture=Join-Path $directory 'service-source';[void](New-Item -ItemType Directory -Path $fixture)
    foreach($name in @('src','codegen')){Copy-Item -LiteralPath (Join-Path $root $name) -Destination $fixture -Recurse}
    foreach($name in @('build.rs','Cargo.lock')){Copy-Item -LiteralPath (Join-Path $root $name) -Destination $fixture}
    [void](New-Item -ItemType Directory -Path (Join-Path $fixture 'contracts'));Copy-Item -LiteralPath $inputFile -Destination (Join-Path $fixture 'contracts/datasets.json')
    [void](New-Item -ItemType Directory -Path (Join-Path $fixture 'web'));Copy-Item -LiteralPath (Join-Path $root 'web/dist') -Destination (Join-Path $fixture 'web') -Recurse
    $manifest=[IO.File]::ReadAllText((Join-Path $root 'Cargo.toml')).Replace('name = "dcs-cache-service"','name = "dcs-cache-schema-fixture"').Replace('default-run = "dcs-cache-service"',('default-run = "schema-cache-service"'+[Environment]::NewLine+'autobins = false'))
    $manifest+=[Environment]::NewLine+"[lib]`nname = `"dcs_cache_service`"`npath = `"src/lib.rs`"`n[[bin]]`nname = `"schema-cache-service`"`npath = `"src/main.rs`"`n"
    [IO.File]::WriteAllText((Join-Path $fixture 'Cargo.toml'),$manifest,[Text.UTF8Encoding]::new($false))
    cargo build --offline --manifest-path (Join-Path $fixture 'Cargo.toml') --bin schema-cache-service --target-dir (Join-Path $root 'target');if($LASTEXITCODE -ne 0){throw 'Schema fixture build failed.'}
    $data=Join-Path $directory 'data';Copy-Item -LiteralPath (Join-Path $root 'data') -Destination $data -Recurse
    $rows='[{"account_number":-1,"value":{"signed32":null,"signed64":null,"unsigned32":null,"score":null,"enabled":null,"session_guid":null,"required_marker":7}},{"account_number":0,"value":{"signed32":0,"signed64":0,"unsigned32":0,"score":0,"enabled":false,"session_guid":"00000000-0000-0000-0000-000000000000","required_marker":8}},{"account_number":9223372036854775807,"value":{"signed32":-2147483648,"signed64":-9223372036854775808,"unsigned32":4294967295,"score":1.25,"enabled":true,"session_guid":"00112233-4455-6677-8899-aabbccddeeff","required_marker":9}}]'
    [IO.File]::WriteAllText((Join-Path $data 'nullable_profiles.json'),$rows,[Text.UTF8Encoding]::new($false))
    [IO.File]::WriteAllText((Join-Path $data 'guid_subjects.json'),'["ffffffff-ffff-ffff-ffff-ffffffffffff","00112233-4455-6677-8899-aabbccddeeff","00000000-0000-0000-0000-000000000000","80000000-0000-0000-0000-000000000000","7fffffff-ffff-ffff-ffff-ffffffffffff"]',[Text.UTF8Encoding]::new($false))
    $strings=@("  Alice`r`n",'alice','a b',([string][char]0x00e9),([string][char]0xe000),([char]::ConvertFromUtf32(0x1f600)),('a'*512),(([string][char]0x00e9)*256),([string][char]0x200b),([string][char]0))
    [IO.File]::WriteAllText((Join-Path $data 'string_subjects.json'),($strings|ConvertTo-Json),[Text.UTF8Encoding]::new($false))
    $auth=Join-Path $directory 'auth.json';$rules=@();foreach($pair in @(@('schema-fixture-admin','administrator',@(1,2,3,41,47,59)),@('schema-fixture-reader','reader',@(47)))){
        $sha=[Security.Cryptography.SHA256]::Create();try{$hash=([BitConverter]::ToString($sha.ComputeHash([Text.Encoding]::UTF8.GetBytes($pair[0])))).Replace('-','').ToLowerInvariant()}finally{$sha.Dispose()}
        $rules+=@{subject=$pair[1];token_sha256=$hash;roles=@($pair[1]);datasets=@($pair[2])}
    }
    [IO.File]::WriteAllText($auth,($rules|ConvertTo-Json -Depth 6),[Text.UTF8Encoding]::new($false))
    $snapshots=Join-Path $directory 'snapshots';$profile=@{format_version=1;ignore_environment=$true;listen=('127.0.0.1:'+$Port);data_dir=$data;snapshot_root=$snapshots;auth_file=$auth;refresh_seconds=0}
    $config=Join-Path $directory 'service.json';[IO.File]::WriteAllText($config,($profile|ConvertTo-Json -Depth 6),[Text.UTF8Encoding]::new($false))
    $child=Start-Process -FilePath (Join-Path $root 'target/debug/schema-cache-service.exe') -ArgumentList @('--config-file',('"'+$config+'"')) -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $directory 'server.out') -RedirectStandardError (Join-Path $directory 'server.err')
    $endpoint='http://127.0.0.1:'+$Port+'/';$ready=$false
    for($i=0;$i -lt 100;$i++){if($child.HasExited){throw 'Schema fixture exited.'};try{$status=Invoke-RestMethod ($endpoint+'health/ready') -Headers @{Authorization='Bearer schema-fixture-admin'} -TimeoutSec 1;if($status.read_ready -and $status.datasets.Count -eq 6){$ready=$true;break}}catch{};Start-Sleep -Milliseconds 100}
    if(-not $ready){throw 'Schema fixture not ready.'}
    dotnet run --project (Join-Path $root 'tests/schema-sdk/SchemaSdk.csproj') -c Release --framework $Framework "-p:TargetFramework=$Framework" "-p:GeneratedContracts=$generated" "-p:BaseIntermediateOutputPath=$directory/obj/" "-p:OutputPath=$directory/bin/" -- $endpoint $snapshots $metadata
    if($LASTEXITCODE -ne 0){throw 'Schema SDK parity failed.'};$passed=$true
}finally{
    if($child -and -not $child.HasExited){Stop-Process -Id $child.Id;$child.WaitForExit()}
    Pop-Location;$env:MSBuildEnableWorkloadResolver=$resolver
    foreach($entry in Get-ChildItem Env:DCS_*){[Environment]::SetEnvironmentVariable($entry.Name,$null)};foreach($name in $saved.Keys){[Environment]::SetEnvironmentVariable($name,$saved[$name])}
    @{Passed=$passed;Framework=$Framework;Utc=[DateTime]::UtcNow.ToString('o')}|ConvertTo-Json|Set-Content -LiteralPath (Join-Path $directory 'result.json')
    Write-Output ('Evidence: '+$directory)
}
