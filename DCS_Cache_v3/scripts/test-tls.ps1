param([int]$Port=17220)
$ErrorActionPreference='Stop'
$root=Split-Path -Parent $PSScriptRoot
$directory=Join-Path $root ('.local/tls-test-'+[guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $directory -Force|Out-Null
$key=[Security.Cryptography.RSA]::Create(2048)
$request=[Security.Cryptography.X509Certificates.CertificateRequest]::new('CN=localhost',$key,[Security.Cryptography.HashAlgorithmName]::SHA256,[Security.Cryptography.RSASignaturePadding]::Pkcs1)
$san=[Security.Cryptography.X509Certificates.SubjectAlternativeNameBuilder]::new();$san.AddDnsName('localhost');$san.AddIpAddress([Net.IPAddress]::Loopback)
$request.CertificateExtensions.Add($san.Build())
$certificate=$request.CreateSelfSigned([DateTimeOffset]::UtcNow.AddMinutes(-1),[DateTimeOffset]::UtcNow.AddDays(1))
$certPath=Join-Path $directory 'cert.pem';$keyPath=Join-Path $directory 'key.pem'
[IO.File]::WriteAllText($certPath,$certificate.ExportCertificatePem());[IO.File]::WriteAllText($keyPath,$key.ExportPkcs8PrivateKeyPem())
$exe=Join-Path $root 'target/release/dcs-cache-service.exe';$server=$null
try{
    $server=Start-Process -FilePath $exe -ArgumentList @('--listen',"127.0.0.1:$Port",'--data-dir','data','--snapshot-root',('"'+(Join-Path $directory 'snapshots')+'"'),'--tls-cert',('"'+$certPath+'"'),'--tls-key',('"'+$keyPath+'"'),'--refresh-seconds','0') -WorkingDirectory $root -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $directory 'server.log') -RedirectStandardError (Join-Path $directory 'server.err.log')
    $ready=$false
    for($attempt=0;$attempt -lt 30;$attempt++){
        & $exe --healthcheck --listen "127.0.0.1:$Port" --tls-cert $certPath --tls-key $keyPath *> $null
        if($LASTEXITCODE -eq 0){$ready=$true;break};if($server.HasExited){throw 'TLS server exited'};Start-Sleep -Milliseconds 200
    }
    if(-not $ready){throw 'Trusted TLS readiness check failed'}
    $rejected=$false;try{Invoke-RestMethod "https://127.0.0.1:$Port/health/live" -TimeoutSec 2|Out-Null}catch{$rejected=$true}
    if(-not $rejected){throw 'Untrusted development certificate unexpectedly accepted'}
    @{Passed=$true;Checks=@('native TLS handshake','explicit certificate trust','untrusted certificate rejection');Port=$Port}|ConvertTo-Json|Set-Content -LiteralPath (Join-Path $directory 'result.json')
    Write-Output 'PASS native TLS with explicit trust; default client rejected the untrusted test certificate.'
}finally{if($server -and -not $server.HasExited){Stop-Process -Id $server.Id;$server.WaitForExit()};$certificate.Dispose();$key.Dispose()}
