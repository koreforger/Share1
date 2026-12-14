#requires -Version 5.1
[CmdletBinding()]
param([Parameter(Mandatory=$true)][string]$PolicyFile,[Parameter(Mandatory=$true)][string]$Root,[ValidateSet('Initialize','Once','Run')][string]$Mode='Once',[string]$TokenFile,[string]$DockerContainer)
$ErrorActionPreference='Stop';Import-Module (Join-Path $PSScriptRoot 'proxy/Dcs.Nginx.psm1') -Force
$Root=[IO.Path]::GetFullPath($Root);$policy=Get-DcsProxyPolicy $PolicyFile
if($Mode -eq 'Initialize'){
    if(Test-Path -LiteralPath (Join-Path $Root 'nginx.conf')){throw 'Refusing to replace an existing proxy installation during initialization.'}
    [void][IO.Directory]::CreateDirectory($Root)
    $template=[IO.File]::ReadAllText((Join-Path (Split-Path -Parent $PSScriptRoot) 'deploy/nginx/nginx.conf.template'))
    $template=$template.Replace('__UPSTREAM_SCHEME__',[string]$policy.upstream_scheme).Replace('__BACKEND_TLS_NAME__',[string]$policy.backend_tls_name)
    Write-DcsProxyAtomic (Join-Path $Root 'nginx.conf') $template
    Write-DcsProxyAtomic (Join-Path $Root 'upstreams.conf') "server 127.0.0.1:9 down;`n"
    Write-DcsProxyAtomic (Join-Path $Root 'owner.json') (@{format_version=1;root=$Root;upstream_scheme=$policy.upstream_scheme;backend_tls_name=$policy.backend_tls_name;expected_cluster_id=$policy.expected_cluster_id}|ConvertTo-Json)
    Write-Output 'Initialized proxy configuration; supply TLS files before starting NGINX.';exit 0
}
$owner=Get-Content -LiteralPath (Join-Path $Root 'owner.json') -Raw|ConvertFrom-Json
if($owner.format_version -ne 1 -or $owner.root -ne $Root){throw 'Proxy root ownership does not match.'}
if($owner.upstream_scheme -ne $policy.upstream_scheme -or $owner.backend_tls_name -ne $policy.backend_tls_name -or $owner.expected_cluster_id -ne $policy.expected_cluster_id){throw 'Transport or cluster changes require a separately reviewed proxy installation.'}
if(-not $TokenFile){throw 'A DPAPI current-user readiness token file is required.'}
$secure=ConvertTo-SecureString ((Get-Content -LiteralPath $TokenFile -Raw).Trim());$token=([PSCredential]::new('proxy-readiness',$secure)).GetNetworkCredential().Password
if([string]::IsNullOrEmpty($token) -or $token -match '[\r\n]'){throw 'Invalid readiness credential.'}
$ownership=[IO.File]::Open((Join-Path $Root 'controller.lock'),[IO.FileMode]::OpenOrCreate,[IO.FileAccess]::ReadWrite,[IO.FileShare]::None)
$samples=@{};foreach($node in $policy.nodes){$samples[$node.name]=0}
$previousPolicy=$policy|ConvertTo-Json -Depth 6 -Compress
try{
    do{
        # Re-read validated drain flags and membership every cycle.
        $policy=Get-DcsProxyPolicy $PolicyFile
        if($owner.upstream_scheme -ne $policy.upstream_scheme -or $owner.backend_tls_name -ne $policy.backend_tls_name -or $owner.expected_cluster_id -ne $policy.expected_cluster_id){throw 'Proxy transport or cluster changed; controller stopped.'}
        $currentPolicy=$policy|ConvertTo-Json -Depth 6 -Compress
        if($currentPolicy -ne $previousPolicy){$samples=@{};$previousPolicy=$currentPolicy}
        foreach($node in $policy.nodes){if(-not $samples.ContainsKey($node.name)){$samples[$node.name]=0}}
        try{$status=Set-DcsProxyUpstreams $policy $samples $Root $token $null $DockerContainer}
        catch{$status=@{format_version=1;utc=[DateTime]::UtcNow.ToString('o');state='apply_failed';error_code='proxy_update_failed'};Write-DcsProxyAtomic (Join-Path $Root 'status.json') ($status|ConvertTo-Json -Depth 6);throw 'Proxy health update failed; inspect status and NGINX availability.'}
        Write-DcsProxyAtomic (Join-Path $Root 'status.json') ($status|ConvertTo-Json -Depth 6)
        if($Mode -eq 'Run'){Start-Sleep -Seconds $policy.interval_seconds}
    }while($Mode -eq 'Run')
    $status|ConvertTo-Json -Depth 6
}finally{$ownership.Dispose();$token=$null}
