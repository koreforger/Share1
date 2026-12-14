#requires -Version 5.1
Set-StrictMode -Version 2
function Get-DcsProxyPolicy([string]$Path){
    $policy=Get-Content -LiteralPath $Path -Raw|ConvertFrom-Json
    $allowed=@('format_version','development_loopback_http','expected_cluster_id','upstream_scheme','backend_tls_name','interval_seconds','timeout_milliseconds','ready_samples','nodes')
    if(@($policy.PSObject.Properties.Name|Where-Object {$_ -notin $allowed}).Count -or $policy.format_version -ne 1){throw 'Invalid proxy policy schema.'}
    if($policy.development_loopback_http -isnot [bool] -or $policy.upstream_scheme -notin @('http','https') -or ($policy.upstream_scheme -eq 'http' -and -not $policy.development_loopback_http) -or $policy.backend_tls_name -notmatch '^[A-Za-z0-9][A-Za-z0-9.-]{0,252}$'){throw 'Invalid proxy transport policy.'}
    if($policy.interval_seconds -lt 1 -or $policy.interval_seconds -gt 300 -or $policy.timeout_milliseconds -lt 100 -or $policy.timeout_milliseconds -gt 10000 -or $policy.ready_samples -lt 1 -or $policy.ready_samples -gt 10){throw 'Invalid proxy health bounds.'}
    if($policy.nodes.Count -lt 1 -or $policy.nodes.Count -gt 16 -or @($policy.nodes.name|Select-Object -Unique).Count -ne $policy.nodes.Count){throw 'Invalid proxy node membership.'}
    $identity=[guid]::Empty;if(-not [guid]::TryParse([string]$policy.expected_cluster_id,[ref]$identity) -or $identity -eq [guid]::Empty){throw 'A real expected cluster identity is required.'}
    foreach($node in $policy.nodes){
        if(@($node.PSObject.Properties.Name|Where-Object {$_ -notin @('name','probe_url','upstream','draining','probe_certificate_sha256')}).Count -or $node.name -notmatch '^[A-Za-z0-9_-]{1,64}$' -or $node.upstream -notmatch '^[A-Za-z0-9][A-Za-z0-9.-]{0,252}:[0-9]{1,5}$' -or $node.draining -isnot [bool]){throw 'Invalid proxy node configuration.'}
        $port=[int]($node.upstream -split ':')[-1];if($port -lt 1 -or $port -gt 65535){throw 'Invalid upstream port.'}
        $uri=$null;if(-not [uri]::TryCreate([string]$node.probe_url,[UriKind]::Absolute,[ref]$uri) -or $uri.UserInfo -or $uri.Query -or $uri.Fragment -or $uri.AbsolutePath -ne '/health/ready' -or $uri.Scheme -notin @('http','https')){throw 'Invalid readiness URL.'}
        if($uri.Scheme -eq 'http' -and (-not $policy.development_loopback_http -or -not $uri.IsLoopback)){throw 'Plaintext readiness is restricted to explicit loopback development.'}
        if($node.PSObject.Properties['probe_certificate_sha256'] -and (-not $policy.development_loopback_http -or -not $uri.IsLoopback -or $uri.Scheme -ne 'https' -or $node.probe_certificate_sha256 -notmatch '^[0-9a-fA-F]{64}$')){throw 'Certificate pinning is restricted to synthetic loopback TLS tests.'}
        if($policy.development_loopback_http -and $policy.upstream_scheme -eq 'http' -and ($node.upstream -split ':')[0] -notin @('127.0.0.1','localhost','host.docker.internal')){throw 'Development upstream must address the local test host.'}
    }
    return $policy
}
function Get-DcsProxyReadiness($Node,$Policy,[string]$Token){
    if(-not ('Dcs.Proxy.HealthV1' -as [type])){
        Add-Type -TypeDefinition @'
using System;
using System.IO;
using System.Net;
using System.Net.Security;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
namespace Dcs.Proxy { public static class HealthV1 {
 private static readonly SemaphoreSlim Slots=new SemaphoreSlim(16);
 private static void CleanError(Exception error){var web=error as WebException;if(web!=null&&web.Response!=null)web.Response.Dispose();var aggregate=error as AggregateException;if(aggregate!=null)foreach(var inner in aggregate.Flatten().InnerExceptions)CleanError(inner);}
 private static void Finish(Task<WebResponse> pending) {try{if(pending.Status==TaskStatus.RanToCompletion)pending.Result.Dispose();else if(pending.IsFaulted)CleanError(pending.Exception);}catch{}finally{Slots.Release();}}
 public static string Get(string url,string token,int timeout,string pin) {
  var request=(HttpWebRequest)WebRequest.Create(url);request.Proxy=null;request.Method="GET";request.Accept="application/vnd.dcs.health+json";request.AllowAutoRedirect=false;request.Timeout=timeout;request.ReadWriteTimeout=timeout;request.KeepAlive=false;request.Headers["Authorization"]="Bearer "+token;
  if(!String.IsNullOrEmpty(pin)) request.ServerCertificateValidationCallback=(sender,certificate,chain,errors)=>{
   if(certificate==null||(errors&SslPolicyErrors.RemoteCertificateNameMismatch)!=0)return false;
   using(var cert=new X509Certificate2(certificate)){if(DateTime.Now<cert.NotBefore||DateTime.Now>cert.NotAfter)return false;
   using(var hash=SHA256.Create())return BitConverter.ToString(hash.ComputeHash(cert.RawData)).Replace("-","").Equals(pin,StringComparison.OrdinalIgnoreCase);}
  };
  var clock=System.Diagnostics.Stopwatch.StartNew();
  if(!Slots.Wait(0))return null;var detached=false;
  try {
   var pending=request.GetResponseAsync();var headerRemaining=timeout-(int)clock.ElapsedMilliseconds;
   if(headerRemaining<=0||!pending.Wait(headerRemaining)){detached=true;request.Abort();pending.ContinueWith(Finish,CancellationToken.None,TaskContinuationOptions.ExecuteSynchronously,TaskScheduler.Default);return null;}
   using(var response=(HttpWebResponse)pending.GetAwaiter().GetResult()) {
   if(response.StatusCode!=HttpStatusCode.OK||response.ContentLength>32768)return null;
   using(var stream=response.GetResponseStream())using(var memory=new MemoryStream()) {
    var buffer=new byte[4096];int read;while(true){var remaining=timeout-(int)clock.ElapsedMilliseconds;if(remaining<=0)return null;stream.ReadTimeout=remaining;read=stream.Read(buffer,0,buffer.Length);if(read==0)break;if(memory.Length+read>32768)return null;memory.Write(buffer,0,read);}
    return new UTF8Encoding(false,true).GetString(memory.ToArray());
   }
  }}catch(Exception error){CleanError(error);return null;}finally{request.Abort();if(!detached)Slots.Release();}
 }
}}
'@
    }
    try{
        $pin=$null;if($Node.PSObject.Properties['probe_certificate_sha256']){$pin=[string]$Node.probe_certificate_sha256}
        $json=[Dcs.Proxy.HealthV1]::Get([string]$Node.probe_url,$Token,[int]$Policy.timeout_milliseconds,$pin);if(-not $json){return $false};$status=$json|ConvertFrom-Json
        return ($status.read_ready -is [bool] -and $status.read_ready -and [string]$status.cluster_id -eq [string]$Policy.expected_cluster_id)
    }catch{return $false}
}
function Write-DcsProxyAtomic([string]$Path,[string]$Text){
    $temporary=$Path+'.tmp-'+[guid]::NewGuid().ToString('N');[IO.File]::WriteAllText($temporary,$Text,[Text.UTF8Encoding]::new($false))
    $backup=$Path+'.replace-'+[guid]::NewGuid().ToString('N')
    try{if(Test-Path -LiteralPath $Path){[IO.File]::Replace($temporary,$Path,$backup)}else{[IO.File]::Move($temporary,$Path)}}finally{foreach($owned in @($temporary,$backup)){if(Test-Path -LiteralPath $owned){Remove-Item -LiteralPath $owned}}}
}
function Test-DcsNginxOwner([string]$Root,[string]$Container){
    if($Container -notmatch '^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$'){throw 'An owned Linux NGINX container is required.'}
    $inspection=@(& docker inspect --format '{{.State.Running}}{{println}}{{json .Config.Labels}}' $Container 2>$null)
    if($LASTEXITCODE -ne 0 -or $inspection.Count -lt 2 -or $inspection[0] -ne 'true'){throw 'Proxy container is unavailable.'}
    $labels=($inspection|Select-Object -Skip 1) -join "`n"|ConvertFrom-Json
    if([string]$labels.'dcs.cache.proxy.root' -ne $Root){throw 'Proxy container ownership label does not match the configured root.'}
}
function Invoke-DcsNginxCommand([string]$Root,[string]$Executable,[string]$Container,[switch]$Reload){
    if($Container){
        Test-DcsNginxOwner $Root $Container
        $arguments=@('exec',$Container,'nginx','-c','/etc/nginx/dcs/nginx.conf');if($Reload){$arguments+=@('-s','reload')}else{$arguments+='-t'};$command='docker'
    }else{throw 'This Linux NGINX template requires an owned Docker container.'}
    $old=$ErrorActionPreference;try{$ErrorActionPreference='Continue';$output=& $command @arguments 2>&1;$code=$LASTEXITCODE}finally{$ErrorActionPreference=$old}
    if($code -ne 0){throw 'NGINX configuration verification or reload failed.'}
}
function Set-DcsProxyUpstreams($Policy,[hashtable]$Samples,[string]$Root,[string]$Token,[string]$Executable,[string]$Container){
    Test-DcsNginxOwner $Root $Container
    $rows=@();$lines=@()
    foreach($node in $Policy.nodes){
        $ready=Get-DcsProxyReadiness $node $Policy $Token
        if($ready -and -not $node.draining){$Samples[$node.name]=[Math]::Min([int]$Policy.ready_samples,([int]$Samples[$node.name]+1))}else{$Samples[$node.name]=0}
        $admitted=$Samples[$node.name] -ge [int]$Policy.ready_samples
        if($admitted){$lines+='server '+$node.upstream+' max_fails=1 fail_timeout=2s;'}
        $rows+=@{name=$node.name;ready=$ready;draining=$node.draining;admitted=$admitted;ready_samples=$Samples[$node.name]}
    }
    if($lines.Count -eq 0){$lines=@('server 127.0.0.1:9 down;')}
    $text=($lines -join "`n")+"`n";$path=Join-Path $Root 'upstreams.conf';$previous=[IO.File]::ReadAllText($path);$changed=$text -ne $previous
    if($changed){
        Write-DcsProxyAtomic $path $text
        try{Invoke-DcsNginxCommand $Root $Executable $Container;Invoke-DcsNginxCommand $Root $Executable $Container -Reload}
        catch{Write-DcsProxyAtomic $path $previous;throw}
    }
    return [ordered]@{format_version=1;utc=[DateTime]::UtcNow.ToString('o');state='applied';changed=$changed;nodes=$rows;ready_count=@($rows|Where-Object admitted).Count}
}
Export-ModuleMember -Function Get-DcsProxyPolicy,Get-DcsProxyReadiness,Write-DcsProxyAtomic,Invoke-DcsNginxCommand,Set-DcsProxyUpstreams
