#requires -Version 5.1
[CmdletBinding()]
param([string]$ServerExecutable,[int]$BasePort=17258,[string]$Image='nginx:1.27-alpine')
$ErrorActionPreference='Stop';$root=Split-Path -Parent $PSScriptRoot
if(-not $ServerExecutable){$ServerExecutable=Join-Path $root 'target/debug/dcs-cache-service.exe'}
$directory=Join-Path $root ('.local/nginx-'+[guid]::NewGuid().ToString('N'));[void](New-Item -ItemType Directory -Path $directory)
$proxy=Join-Path $directory 'proxy';$tls=Join-Path $proxy 'tls';[void](New-Item -ItemType Directory -Path $tls -Force)
$container='dcs-cache-proxy-'+[guid]::NewGuid().ToString('N');$processes=New-Object 'System.Collections.Generic.List[Diagnostics.Process]';$checks=New-Object 'System.Collections.Generic.List[string]';$passed=$false;$created=$false
$openssl=(Get-Command openssl -ErrorAction SilentlyContinue).Source
if(-not $openssl){$openssl='C:/Program Files/Git/usr/bin/openssl.exe'}
$saved=@{};foreach($entry in Get-ChildItem Env:DCS_*){$saved[$entry.Name]=$entry.Value;[Environment]::SetEnvironmentVariable($entry.Name,$null)}
$resolver=$env:MSBuildEnableWorkloadResolver;$env:MSBuildEnableWorkloadResolver='false'
Import-Module (Join-Path $PSScriptRoot 'proxy/Dcs.Nginx.psm1') -Force
function Assert([bool]$Condition,[string]$Message){if(-not $Condition){throw $Message}}
function Pass([string]$Name){$checks.Add($Name);Write-Output ('PASS '+$Name)}
function Eventually([scriptblock]$Condition,[string]$Message){for($i=0;$i -lt 100;$i++){if(& $Condition){return};Start-Sleep -Milliseconds 50};throw $Message}
function Native([string]$Command,[string[]]$Arguments,[string]$Name){$old=$ErrorActionPreference;try{$ErrorActionPreference='Continue';& $Command @Arguments *> (Join-Path $directory ($Name+'.log'));$code=$LASTEXITCODE}finally{$ErrorActionPreference=$old};if($code -ne 0){throw ('Native fixture command failed: '+$Name)}}
function SaveJson([string]$Path,$Value){[IO.File]::WriteAllText($Path,($Value|ConvertTo-Json -Depth 12),[Text.UTF8Encoding]::new($false))}
function Send([string]$Path,[string]$Method='GET',[string]$Body=$null,[string]$Pin=$certificateHash){return [Dcs.Proxy.TestHttp]::Send(('https://127.0.0.1:'+($BasePort+2)+$Path),$Pin,'proxy-fixture',$Method,$Body)}
function Apply(){return Set-DcsProxyUpstreams (Get-DcsProxyPolicy $policyFile) $samples $proxy 'proxy-fixture' $null $container}
function SetState([string]$Name,[bool]$Ready,[string]$Identity=$cluster,[bool]$LookupFailure=$false,[bool]$Drip=$false){SaveJson (Join-Path $directory ($Name+'.json')) @{ready=$Ready;cluster_id=$Identity;lookup_failure=$LookupFailure;drip=$Drip}}
function Counts([string]$Name){return Get-Content -LiteralPath (Join-Path $directory ($Name+'-counts.json')) -Raw|ConvertFrom-Json}
function StartRust([string]$Name,[int]$Port){
    $config=Join-Path $directory ($Name+'-service.json');SaveJson $config @{format_version=1;ignore_environment=$true;listen=('0.0.0.0:'+$Port);data_dir=(Join-Path $root 'data');snapshot_root=(Join-Path $directory ($Name+'-snapshots'));auth_file=$auth;refresh_seconds=0;tls_cert=(Join-Path $directory 'backend.crt');tls_key=(Join-Path $directory 'backend.key')}
    $process=Start-Process -FilePath $ServerExecutable -ArgumentList @('--config-file',('"'+$config+'"')) -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $directory ($Name+'.out')) -RedirectStandardError (Join-Path $directory ($Name+'.err'));$processes.Add($process)
    for($i=0;$i -lt 100;$i++){if($process.HasExited){throw 'Rust TLS fixture exited.'};$reply=[Dcs.Proxy.TestHttp]::Send(('https://127.0.0.1:'+$Port+'/health/ready'),$certificateHash,'proxy-fixture','GET',$null);if($reply.Status -eq 200){return $process};Start-Sleep -Milliseconds 100};throw 'Rust TLS fixture not ready.'
}
try{
    Native 'docker' @('image','inspect',$Image) 'image-present'
    Native $openssl @('req','-x509','-newkey','rsa:2048','-nodes','-keyout',(Join-Path $directory 'ca.key'),'-out',(Join-Path $directory 'ca.crt'),'-days','1','-subj','/CN=DcsCacheProxyFixture','-addext','basicConstraints=critical,CA:TRUE','-addext','keyUsage=critical,keyCertSign,cRLSign') 'ca'
    Native $openssl @('req','-new','-newkey','rsa:2048','-nodes','-keyout',(Join-Path $directory 'backend.key'),'-out',(Join-Path $directory 'backend.csr'),'-subj','/CN=cache.backend.test') 'csr'
    [IO.File]::WriteAllText((Join-Path $directory 'cert.ext'),"subjectAltName=DNS:cache.backend.test,DNS:localhost,IP:127.0.0.1`nbasicConstraints=critical,CA:FALSE`nkeyUsage=critical,digitalSignature,keyEncipherment`nextendedKeyUsage=serverAuth`n")
    Native $openssl @('x509','-req','-in',(Join-Path $directory 'backend.csr'),'-CA',(Join-Path $directory 'ca.crt'),'-CAkey',(Join-Path $directory 'ca.key'),'-CAcreateserial','-out',(Join-Path $directory 'backend.crt'),'-days','1','-sha256','-extfile',(Join-Path $directory 'cert.ext')) 'certificate'
    Native $openssl @('x509','-in',(Join-Path $directory 'backend.crt'),'-outform','DER','-out',(Join-Path $directory 'backend.der')) 'certificate-der'
    $certificateHash=(Get-FileHash -LiteralPath (Join-Path $directory 'backend.der') -Algorithm SHA256).Hash
    Add-Type -TypeDefinition @'
using System;
using System.IO;
using System.Net;
using System.Net.Security;
using System.Security.Cryptography;
using System.Threading.Tasks;
namespace Dcs.Proxy {public sealed class Reply {public int Status;public string Body;}public static class TestHttp {
 public static Reply Send(string url,string pin,string token,string method,string body){
  var request=(HttpWebRequest)WebRequest.Create(url);request.Method=method;request.Timeout=5000;request.ReadWriteTimeout=5000;request.KeepAlive=false;request.Headers["Authorization"]="Bearer "+token;
  request.ServerCertificateValidationCallback=(sender,certificate,chain,errors)=>{if(certificate==null||(errors&SslPolicyErrors.RemoteCertificateNameMismatch)!=0)return false;using(var hash=SHA256.Create())return BitConverter.ToString(hash.ComputeHash(certificate.GetRawCertData())).Replace("-","").Equals(pin,StringComparison.OrdinalIgnoreCase);};
  try{if(body!=null&&method!="GET"){var bytes=System.Text.Encoding.UTF8.GetBytes(body);request.ContentType="application/json";request.ContentLength=bytes.Length;using(var stream=request.GetRequestStream())stream.Write(bytes,0,bytes.Length);}using(var response=(HttpWebResponse)request.GetResponse())using(var reader=new StreamReader(response.GetResponseStream()))return new Reply{Status=(int)response.StatusCode,Body=reader.ReadToEnd()};}
  catch(WebException error){var response=error.Response as HttpWebResponse;if(response==null)return new Reply{Status=0,Body="transport_failed"};using(response)using(var reader=new StreamReader(response.GetResponseStream()))return new Reply{Status=(int)response.StatusCode,Body=reader.ReadToEnd()};}finally{request.Abort();}
 }
 public static Task<Reply> Begin(string url,string pin,string token){return Task.Run(()=>Send(url,pin,token,"GET",null));}
}}
'@
    $auth=Join-Path $directory 'auth.json';$sha=[Security.Cryptography.SHA256]::Create();try{$hash=([BitConverter]::ToString($sha.ComputeHash([Text.Encoding]::UTF8.GetBytes('proxy-fixture')))).Replace('-','').ToLowerInvariant()}finally{$sha.Dispose()};[IO.File]::WriteAllText($auth,('[{"subject":"proxy","token_sha256":"'+$hash+'","roles":["administrator"],"datasets":[1,2,3]}]'))
    $a=StartRust 'a' $BasePort;$reply=[Dcs.Proxy.TestHttp]::Send(('https://127.0.0.1:'+$BasePort+'/health/ready'),$certificateHash,'proxy-fixture','GET',$null);$cluster=($reply.Body|ConvertFrom-Json).cluster_id
    $bRoot=Join-Path $directory 'b-snapshots';[void](New-Item -ItemType Directory -Path $bRoot);Get-ChildItem -LiteralPath (Join-Path $directory 'a-snapshots') -File|Where-Object Name -ne 'writer.lock'|ForEach-Object {Copy-Item -LiteralPath $_.FullName -Destination $bRoot}
    $b=StartRust 'b' ($BasePort+1)
    $nodes=@(@{name='a';probe_url=('https://127.0.0.1:'+$BasePort+'/health/ready');probe_certificate_sha256=$certificateHash;upstream=('host.docker.internal:'+$BasePort);draining=$false},@{name='b';probe_url=('https://127.0.0.1:'+($BasePort+1)+'/health/ready');probe_certificate_sha256=$certificateHash;upstream=('host.docker.internal:'+($BasePort+1));draining=$false})
    $policy=@{format_version=1;development_loopback_http=$true;expected_cluster_id=$cluster;upstream_scheme='https';backend_tls_name='cache.backend.test';interval_seconds=1;timeout_milliseconds=750;ready_samples=2;nodes=$nodes};$policyFile=Join-Path $directory 'policy.json';SaveJson $policyFile $policy
    & (Join-Path $PSScriptRoot 'update-nginx.ps1') -Mode Initialize -PolicyFile $policyFile -Root $proxy
    Copy-Item -LiteralPath (Join-Path $directory 'backend.crt') -Destination (Join-Path $tls 'frontend.crt');Copy-Item -LiteralPath (Join-Path $directory 'backend.key') -Destination (Join-Path $tls 'frontend.key');Copy-Item -LiteralPath (Join-Path $directory 'ca.crt') -Destination (Join-Path $tls 'backend-ca.crt')
    Native 'docker' @('run','-d','--rm','--pull','never','--name',$container,'--label',('dcs.cache.proxy.root='+$proxy),'--mount',('type=bind,source='+$proxy+',target=/etc/nginx/dcs,readonly'),'--publish',('127.0.0.1:'+($BasePort+2)+':8443'),'--log-opt','max-size=2m','--log-opt','max-file=2',$Image,'nginx','-c','/etc/nginx/dcs/nginx.conf','-g','daemon off;') 'container-start';$created=$true
    $refused=$false;try{Invoke-DcsNginxCommand ($proxy+'-unowned') $null $container}catch{$refused=$true};Assert $refused 'Controller accepted a foreign root/container binding.'
    $invalid=Join-Path $directory 'invalid-policy.json';$copy=($policy|ConvertTo-Json -Depth 12)|ConvertFrom-Json;$copy.nodes[0].upstream='host.docker.internal:443; injected';SaveJson $invalid $copy;$refused=$false;try{Get-DcsProxyPolicy $invalid|Out-Null}catch{$refused=$true};Assert $refused 'NGINX directive injection was accepted.'
    $copy=($policy|ConvertTo-Json -Depth 12)|ConvertFrom-Json;$copy.development_loopback_http=$false;SaveJson $invalid $copy;$refused=$false;try{Get-DcsProxyPolicy $invalid|Out-Null}catch{$refused=$true};Assert $refused 'Synthetic certificate pin escaped development policy.';Pass 'policy injection, synthetic trust and target ownership guards'
    for($i=0;$i -lt 50;$i++){if((Send '/health/ready').Status -ne 0){break};Start-Sleep -Milliseconds 100}
    $samples=@{a=0;b=0};$first=Apply;Assert ($first.ready_count -eq 0) 'First health sample bypassed recovery hysteresis.';$second=Apply;Assert ($second.ready_count -eq 2) 'Healthy Rust nodes were not admitted.';Start-Sleep -Milliseconds 200
    dotnet run --project (Join-Path $root 'tests/proxy-sdk/ProxySdk.csproj') -c Release -- ('https://127.0.0.1:'+($BasePort+2)+'/') $certificateHash
    Assert ($LASTEXITCODE -eq 0) 'Actual Rust TLS proxy SDK test failed.';Pass 'actual Rust/TLS/JSON/binary/generated-client routing'
    Assert ((Send '/health/ready' 'GET' $null ('f'*64)).Status -eq 0) 'Wrong frontend certificate pin was accepted.';Pass 'frontend certificate identity'
    Stop-Process -Id $a.Id;$a.WaitForExit();$result=Apply;Assert ($result.ready_count -eq 1) 'Stopped node stayed routed.';Eventually { (Send '/health/ready').Status -eq 200 } 'Surviving Rust node did not serve readiness.'
    $a=StartRust 'a' $BasePort;$result=Apply;Assert ($result.ready_count -eq 1) 'Recovered node skipped hysteresis.';$result=Apply;Assert ($result.ready_count -eq 2) 'Recovered node not readmitted.';Pass 'dead-node exclusion and recovery hysteresis'
    foreach($process in @($a,$b)){Stop-Process -Id $process.Id;$process.WaitForExit()}
    foreach($name in @('a','b')){SetState $name $true;$offset=if($name -eq 'a'){0}else{1};$process=Start-Process -FilePath (Get-Command node).Source -ArgumentList @((Join-Path $root 'tests/proxy-fixture/server.mjs'),$name,($BasePort+3+$offset),($BasePort+$offset),$directory) -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $directory ($name+'-mock.out')) -RedirectStandardError (Join-Path $directory ($name+'-mock.err'));$processes.Add($process);$policy.nodes[$offset].Remove('probe_certificate_sha256');$policy.nodes[$offset].probe_url='http://127.0.0.1:'+($BasePort+3+$offset)+'/health/ready'}
    $policy.ready_samples=1;SaveJson $policyFile $policy;Start-Sleep -Milliseconds 500;$null=Apply
    SetState 'a' $false;$result=Apply;Assert ($result.ready_count -eq 1) 'TCP-live but unready node was admitted.';Eventually { (Send '/').Body -eq 'b' } 'New traffic reached unready node.';Pass 'protected application readiness instead of TCP health'
    SetState 'a' $true;SetState 'b' $true ([guid]::NewGuid().ToString());$result=Apply;Assert ($result.ready_count -eq 1) 'Foreign cluster was admitted.';Eventually { (Send '/').Body -eq 'a' } 'Traffic reached a foreign cluster.';Pass 'cluster identity isolation'
    SetState 'a' $false;$null=Apply;Eventually { (Send '/v1/lookups' 'POST' '{}').Status -eq 503 } 'All-unready pool did not fail closed.';Pass 'all-unready technical503'
    SetState 'a' $true;SetState 'b' $true;$null=Apply;Eventually { (Send '/').Status -eq 200 } 'Ready pool did not converge before administrative retry test.'
    $before=(Counts 'a').admin+(Counts 'b').admin;$reply=Send '/v1/admin/fail' 'POST' '{}';$after=(Counts 'a').admin+(Counts 'b').admin;Assert ($reply.Status -eq 503 -and $after-$before -eq 1) 'Administrative POST was replayed.';Pass 'administrative failure has no proxy retry'
    SetState 'a' $true $cluster $true;$null=Apply
    for($i=0;$i -lt 6;$i++){Assert ((Send '/v1/lookups' 'POST' '{}').Status -eq 200) 'Lookup retry failed to use healthy sibling.'};Assert ((Counts 'a').lookup -gt 0) 'Lookup failure node was not exercised.';Pass 'bounded idempotent lookup POST retry'
    SetState 'a' $true;$policy.nodes[1].draining=$true;SaveJson $policyFile $policy;$null=Apply
    $slow=[Dcs.Proxy.TestHttp]::Begin(('https://127.0.0.1:'+($BasePort+2)+'/slow'),$certificateHash,'proxy-fixture')
    for($i=0;$i -lt 50 -and (Counts 'a').slow -eq 0;$i++){Start-Sleep -Milliseconds 20};Assert ((Counts 'a').slow -gt 0) 'Inflight drain fixture did not start.'
    $policy.nodes[0].draining=$true;$policy.nodes[1].draining=$false;SaveJson $policyFile $policy;$null=Apply
    Eventually { (Send '/').Body -eq 'b' } 'Draining node received a new connection.';$drained=$slow.GetAwaiter().GetResult();Assert ($drained.Status -eq 200 -and $drained.Body -eq 'a') 'Inflight request did not finish during graceful reload.';Pass 'graceful drain preserves inflight and reroutes new requests'
    SetState 'a' $true $cluster $false $true;$clock=[Diagnostics.Stopwatch]::StartNew();$result=Apply;Assert ($clock.Elapsed.TotalSeconds -lt 3 -and @($result.nodes|Where-Object name -eq 'a')[0].ready -eq $false) 'Readiness drip exceeded its total deadline.';SetState 'a' $true;Pass 'bounded health response and total deadline'
    $nodeState=Get-Content -LiteralPath (Join-Path $directory 'a.json') -Raw|ConvertFrom-Json;$nodeState|Add-Member stall_headers $true;SaveJson (Join-Path $directory 'a.json') $nodeState
    for($i=0;$i -lt 3;$i++){$clock=[Diagnostics.Stopwatch]::StartNew();$result=Apply;Assert ($clock.Elapsed.TotalSeconds -lt 3 -and @($result.nodes|Where-Object name -eq 'a')[0].ready -eq $false) 'Header timeout did not honor the application deadline.'}
    $probeType='Dcs.Proxy.HealthV1' -as [type];$slots=$probeType.GetField('Slots',([Reflection.BindingFlags]::NonPublic -bor [Reflection.BindingFlags]::Static)).GetValue($null);Eventually {$slots.CurrentCount -eq 16} 'Timed-out readiness operations leaked admission slots.';SetState 'a' $true;Pass 'repeated header cancellation releases bounded probe admission'
    $policy.nodes[0].draining=$false;SaveJson $policyFile $policy;$null=Apply
    $main=Join-Path $proxy 'nginx.conf';$original=[IO.File]::ReadAllText($main);$oldUpstream=[IO.File]::ReadAllText((Join-Path $proxy 'upstreams.conf'));[IO.File]::AppendAllText($main,"`ninvalid_fixture_directive;`n");$policy.nodes[0].draining=$true;SaveJson $policyFile $policy
    $refused=$false;try{$null=Apply}catch{$refused=$true};Assert ($refused -and [IO.File]::ReadAllText((Join-Path $proxy 'upstreams.conf')) -eq $oldUpstream) 'Failed configuration did not restore the prior upstream file.';[IO.File]::WriteAllText($main,$original);$null=Apply;Pass 'configuration validation and atomic rollback'
    $badName=$original.Replace('proxy_ssl_name cache.backend.test;','proxy_ssl_name wrong.backend.test;');[IO.File]::WriteAllText($main,$badName);Invoke-DcsNginxCommand $proxy $null $container;Invoke-DcsNginxCommand $proxy $null $container -Reload;Start-Sleep -Milliseconds 200;Assert ((Send '/').Status -eq 503) 'Backend TLS name mismatch was accepted.';[IO.File]::WriteAllText($main,$original);Invoke-DcsNginxCommand $proxy $null $container -Reload;Start-Sleep -Milliseconds 200;Assert ((Send '/').Status -eq 200) 'Backend TLS trust/name restoration failed.';Pass 'backend TLS certificate name verification'
    Native $openssl @('req','-x509','-newkey','rsa:2048','-nodes','-keyout',(Join-Path $directory 'other-ca.key'),'-out',(Join-Path $directory 'other-ca.crt'),'-days','1','-subj','/CN=UntrustedProxyFixture','-addext','basicConstraints=critical,CA:TRUE') 'other-ca'
    Copy-Item -LiteralPath (Join-Path $directory 'other-ca.crt') -Destination (Join-Path $tls 'backend-ca.crt') -Force;Invoke-DcsNginxCommand $proxy $null $container -Reload;Eventually { (Send '/').Status -eq 503 } 'Untrusted backend certificate chain was accepted.'
    Copy-Item -LiteralPath (Join-Path $directory 'ca.crt') -Destination (Join-Path $tls 'backend-ca.crt') -Force;Invoke-DcsNginxCommand $proxy $null $container -Reload;Eventually { (Send '/').Status -eq 200 } 'Backend trust restoration failed.';Pass 'backend certificate chain verification'
    $tokenFile=Join-Path $directory 'reader.dpapi';ConvertTo-SecureString 'proxy-fixture' -AsPlainText -Force|ConvertFrom-SecureString|Set-Content -LiteralPath $tokenFile
    & (Join-Path $PSScriptRoot 'update-nginx.ps1') -Mode Once -PolicyFile $policyFile -Root $proxy -TokenFile $tokenFile -DockerContainer $container|Out-Null
    & powershell.exe -NoProfile -File (Join-Path $PSScriptRoot 'monitor-nginx.ps1') -Root $proxy *> (Join-Path $directory 'monitor.log');Assert ($LASTEXITCODE -eq 0) 'Proxy monitor did not accept fresh healthy status.';Pass 'PS5.1 protected token controller and health monitor'
    $statusPath=Join-Path $proxy 'status.json';$healthyStatus=[IO.File]::ReadAllText($statusPath)
    foreach($fault in @(@{format_version=1;utc=[DateTime]::UtcNow.AddMinutes(-5).ToString('o');state='applied';ready_count=1},@{format_version=1;utc=[DateTime]::UtcNow.ToString('o');state='applied';ready_count=0},@{format_version=1;utc=[DateTime]::UtcNow.ToString('o');state='apply_failed';ready_count=1})){
        SaveJson $statusPath $fault;& powershell.exe -NoProfile -File (Join-Path $PSScriptRoot 'monitor-nginx.ps1') -Root $proxy *> (Join-Path $directory 'monitor-fault.log');Assert ($LASTEXITCODE -eq 2) 'Proxy monitor missed stale/no-ready/failed status.'
    }
    [IO.File]::WriteAllText($statusPath,$healthyStatus);Pass 'monitor rejects stale, failed and no-ready status'
    $logs=& docker logs $container 2>&1;[IO.File]::WriteAllText((Join-Path $directory 'proxy.log'),($logs -join "`n"));Assert (-not (($logs -join "`n") -match 'proxy-fixture|10000000001')) 'Proxy logs exposed credential/key material.';Pass 'bounded route logs exclude credentials and query keys'
    $passed=$true
}finally{
    foreach($process in $processes){if(-not $process.HasExited){Stop-Process -Id $process.Id;$process.WaitForExit()};$process.Dispose()}
    if($created){$labelsRaw=& docker inspect --format '{{json .Config.Labels}}' $container 2>$null;if($LASTEXITCODE -eq 0 -and ($labelsRaw|ConvertFrom-Json).'dcs.cache.proxy.root' -eq $proxy){& docker rm -f $container *> (Join-Path $directory 'container-cleanup.log')}}
    $env:MSBuildEnableWorkloadResolver=$resolver;foreach($entry in Get-ChildItem Env:DCS_*){[Environment]::SetEnvironmentVariable($entry.Name,$null)};foreach($name in $saved.Keys){[Environment]::SetEnvironmentVariable($name,$saved[$name])}
    @{Passed=$passed;Checks=@($checks.ToArray());PowerShellVersion=$PSVersionTable.PSVersion.ToString();Utc=[DateTime]::UtcNow.ToString('o');ProductionQualified=$false}|ConvertTo-Json -Depth 6|Set-Content -LiteralPath (Join-Path $directory 'result.json');Write-Output ('Evidence: '+$directory)
}
