#requires -Version 5.1
[CmdletBinding()]
param([Parameter(Mandatory=$true)][string]$ArchivePath,[int]$Port=17230,[string]$ExpectedSourceFingerprint,[string]$ExpectedArchiveSha256)
$ErrorActionPreference='Stop'
$root=Split-Path -Parent $PSScriptRoot
$directory=Join-Path $root ('.local/bundle-validation-'+[guid]::NewGuid().ToString('N'))
[void](New-Item -ItemType Directory -Path $directory)
$bundle=Join-Path $directory 'extracted';$server=$null;$passed=$false
$saved=@{};foreach($entry in Get-ChildItem Env:DCS_*){$saved[$entry.Name]=$entry.Value;[Environment]::SetEnvironmentVariable($entry.Name,$null)}
try{
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    if($ExpectedArchiveSha256 -and (Get-FileHash -LiteralPath $ArchivePath -Algorithm SHA256).Hash -ne $ExpectedArchiveSha256){throw 'Archive identity mismatch.'}
    [IO.Compression.ZipFile]::ExtractToDirectory([IO.Path]::GetFullPath($ArchivePath),$bundle)
    $manifest=Get-Content -LiteralPath (Join-Path $bundle 'bundle-manifest.json') -Raw|ConvertFrom-Json
    if($manifest.FormatVersion -ne 1 -or $manifest.Platform -ne 'win-x64' -or $manifest.ProductionQualified -ne $false){throw 'Invalid package manifest.'}
    if($ExpectedSourceFingerprint -and $manifest.SourceFingerprint -ne $ExpectedSourceFingerprint){throw 'Package source fingerprint mismatch.'}
    $prefix=[IO.Path]::GetFullPath($bundle)+[IO.Path]::DirectorySeparatorChar
    $seen=New-Object 'System.Collections.Generic.HashSet[string]' ([StringComparer]::OrdinalIgnoreCase)
    foreach($entry in $manifest.Files){
        if([IO.Path]::IsPathRooted($entry.Path) -or $entry.Path.Contains(':') -or $entry.Path -match '(^|[/\\])\.\.([/\\]|$)' -or -not $seen.Add([string]$entry.Path)){throw 'Invalid or duplicate manifest path.'}
        $path=[IO.Path]::GetFullPath((Join-Path $bundle $entry.Path))
        if(-not $path.StartsWith($prefix,[StringComparison]::OrdinalIgnoreCase)){throw 'Manifest path escapes bundle.'}
        $item=Get-Item -LiteralPath $path
        if(($item.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0 -or $item.Length -ne $entry.Length -or (Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash -ne $entry.Sha256){throw 'Package integrity failure.'}
    }
    if(@(Get-ChildItem -LiteralPath $bundle -File -Recurse).Count -ne $seen.Count+1){throw 'Unlisted package files.'}
    if((Get-FileHash -LiteralPath (Join-Path $bundle 'contracts/datasets.json') -Algorithm SHA256).Hash -ne $manifest.ContractSha256){throw 'Contract identity mismatch.'}
    foreach($required in @('server/contract-gen.exe','contracts/examples/key-types.json','contracts/compatibility/original-v2.json','deploy/nginx/nginx.conf.template','deploy/nginx/proxy-policy.example.json','scripts/update-nginx.ps1','scripts/proxy/Dcs.Nginx.psm1','scripts/monitor-nginx.ps1','docs/INSTALLATION.md','docs/CONFIGURATION.md','docs/EXTENDING_CACHES.md','docs/SDK_GUIDE.md','docs/MONITORING.md','docs/RUNBOOKS.md','docs/RELEASE.md')){if(-not $seen.Contains($required)){throw 'Required generator/proxy payload missing.'}}
    foreach($framework in @('net8.0','net10.0')){
        foreach($name in @('Dcs.MemLib.Sample.dll','Dcs.MemLib.dll','Dcs.MemLib.Sample.runtimeconfig.json')){
            if(-not $seen.Contains('client/'+$framework+'/'+$name)){throw 'Missing framework package output.'}
        }
        $runtime=Get-Content -LiteralPath (Join-Path $bundle ('client/'+$framework+'/Dcs.MemLib.Sample.runtimeconfig.json')) -Raw|ConvertFrom-Json
        if($runtime.runtimeOptions.tfm -ne $framework){throw 'Wrong packaged executable target framework.'}
    }
    foreach($id in @('Dcs.MemLib','Dcs.MemLib.DependencyInjection')){
        $file='packages/'+$id+'.'+$manifest.Version+'.nupkg'
        if(-not $seen.Contains($file)){throw 'Required SDK NuGet package missing or version mismatch.'}
        $package=[IO.Compression.ZipFile]::OpenRead((Join-Path $bundle $file))
        try{foreach($framework in @('net8.0','net10.0')){if(-not $package.GetEntry('lib/'+$framework+'/'+$id+'.dll')){throw 'NuGet package is missing a supported framework.'}}}finally{$package.Dispose()}
    }
    if(-not (Get-Content -LiteralPath (Join-Path $bundle 'contracts/registration.sql') -Raw).Contains($manifest.ContractSha256)){throw 'SQL registration does not match packaged contract.'}
    $server=Start-Process -FilePath (Join-Path $bundle 'server/dcs-cache-service.exe') -ArgumentList @('--listen',('127.0.0.1:'+$Port),'--data-dir',('"'+(Join-Path $bundle 'data')+'"'),'--snapshot-root',('"'+(Join-Path $directory 'snapshots')+'"'),'--refresh-seconds','0') -WorkingDirectory $bundle -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $directory 'server.out') -RedirectStandardError (Join-Path $directory 'server.err')
    $base='http://127.0.0.1:'+$Port;$ready=$false
    for($attempt=0;$attempt -lt 100;$attempt++){
        if($server.HasExited){throw 'Packaged service exited.'}
        try{$state=Invoke-RestMethod ($base+'/health/ready') -TimeoutSec 1;if($state.read_ready){$ready=$true;break}}catch{}
        Start-Sleep -Milliseconds 100
    }
    if(-not $ready){throw 'Packaged service did not become ready.'}
    $compiled=Invoke-RestMethod ($base+'/v1/contracts') -TimeoutSec 10
    $packaged=Get-Content -LiteralPath (Join-Path $bundle 'contracts/schema-metadata.json') -Raw|ConvertFrom-Json
    if(($compiled|ConvertTo-Json -Depth 20 -Compress) -ne ($packaged|ConvertTo-Json -Depth 20 -Compress)){throw 'Packaged schema metadata differs from actual service.'}
    if(-not @(Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction Stop|Where-Object OwningProcess -eq $server.Id).Count){throw 'Readiness response was not from the owned packaged process.'}
    $webRoot=Join-Path $bundle 'web/dist'
    foreach($file in Get-ChildItem -LiteralPath $webRoot -File -Recurse){
        $relative=$file.FullName.Substring($webRoot.Length+1).Replace('\','/')
        $url=if($relative -eq 'index.html'){$base+'/admin'}else{$base+'/'+$relative}
        $download=Join-Path $directory ([guid]::NewGuid().ToString('N')+'.asset')
        Invoke-WebRequest -UseBasicParsing -Uri $url -OutFile $download -TimeoutSec 10
        if((Get-FileHash -LiteralPath $download -Algorithm SHA256).Hash -ne (Get-FileHash -LiteralPath $file.FullName -Algorithm SHA256).Hash){throw 'Embedded asset differs from packaged asset.'}
    }
    foreach($framework in @('net8.0','net10.0')){
        foreach($mode in @(@{Transport='rest';Protocol='json'},@{Transport='rest';Protocol='binary'},@{Transport='mmap';Protocol='binary'},@{Transport='auto';Protocol='json'})){
            $arguments=@((Join-Path $bundle ('client/'+$framework+'/Dcs.MemLib.Sample.dll')),'query','--url',($base+'/'),'--account','10000000001','--transport',$mode.Transport,'--protocol',$mode.Protocol,'--snapshot-root',(Join-Path $directory 'snapshots'))
            $answer=& dotnet @arguments
            if($LASTEXITCODE -ne 0){throw 'Packaged SDK execution failed.'}
            $result=($answer -join [Environment]::NewLine)|ConvertFrom-Json
            $sourceRows=Get-Content -LiteralPath (Join-Path $bundle 'data/payment_frequency.json') -Raw|ConvertFrom-Json
            $expected=$sourceRows[0].value
            if($result.wealth.Status -ne 'Found' -or $result.wealth.Value -ne $true -or $result.payment.Status -ne 'Found' -or $null -eq $result.payment.Value){throw 'Packaged SDK returned incorrect synthetic results.'}
            foreach($name in $expected.PSObject.Properties.Name){if($result.payment.Value.$name -ne $expected.$name){throw 'Packaged SDK value differs from its synthetic source.'}}
        }
    }
    $passed=$true;Write-Output 'PASS extracted package integrity, service, all embedded assets and .NET8/10 REST/mmap/Auto queries.'
}finally{
    if($server -and -not $server.HasExited){Stop-Process -Id $server.Id;$server.WaitForExit()}
    foreach($entry in Get-ChildItem Env:DCS_*){[Environment]::SetEnvironmentVariable($entry.Name,$null)}
    foreach($name in $saved.Keys){[Environment]::SetEnvironmentVariable($name,$saved[$name])}
    @{Passed=$passed;ArchiveSha256=(Get-FileHash -LiteralPath $ArchivePath -Algorithm SHA256).Hash;ProductionQualified=$false;Utc=[DateTime]::UtcNow.ToString('o')}|ConvertTo-Json|Set-Content -LiteralPath (Join-Path $directory 'result.json') -Encoding UTF8
    Write-Output ('Evidence: '+$directory)
}
