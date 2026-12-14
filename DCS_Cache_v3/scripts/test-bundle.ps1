$ErrorActionPreference='Stop'
$root=Split-Path -Parent $PSScriptRoot
$bundle=Join-Path $root 'artifacts/DcsCache-0.2.0-win-x64'
$executable=Join-Path $bundle 'server/dcs-cache-service.exe'
if((Get-FileHash -LiteralPath $executable).Hash -ne (Get-FileHash -LiteralPath (Join-Path $root 'target/release/dcs-cache-service.exe')).Hash){throw 'Bundle executable differs from the tested release build'}
$server=$null
try{
    $server=Start-Process -FilePath $executable -ArgumentList @('--listen','127.0.0.1:17230','--data-dir',('"'+(Join-Path $bundle 'data')+'"'),'--snapshot-root',('"'+(Join-Path $root '.local/bundle-validation')+'"'),'--refresh-seconds','0') -WorkingDirectory $bundle -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $root '.local/bundle-validation.log') -RedirectStandardError (Join-Path $root '.local/bundle-validation.err.log')
    $ready=$false
    for($i=0;$i -lt 40;$i++){
        try{$status=Invoke-RestMethod 'http://127.0.0.1:17230/health/ready' -TimeoutSec 1;if($status.status -eq 'ready'){$ready=$true;break}}catch{Start-Sleep -Milliseconds 100}
    }
    if(-not $ready){throw 'Packaged service did not become ready'}
    $page=Invoke-WebRequest 'http://127.0.0.1:17230/admin'
    if($page.Content -notmatch 'DCS'){throw 'Embedded admin page missing'}
    $entry=Get-Content -LiteralPath (Join-Path $root 'web/dist/index.html') -Raw
    if($page.Content -ne $entry){throw 'Embedded admin page differs from built Vue entry point'}
    dotnet (Join-Path $bundle 'client/Dcs.MemLib.Sample.dll') query --url 'http://127.0.0.1:17230/' | Out-Null
    if($LASTEXITCODE -ne 0){throw 'Packaged console query failed'}
    Write-Output 'PASS packaged standalone executable, embedded admin entry and published C# console.'
}finally{
    if($server -and -not $server.HasExited){Stop-Process -Id $server.Id;$server.WaitForExit()}
}
