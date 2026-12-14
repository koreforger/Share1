param([switch]$Native)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
$env:PATH = (Join-Path (Get-Location) '.tools/cmake-official/cmake-4.2.0-windows-x86_64/bin') + ';' + $env:PATH
$env:PATH = (Join-Path (Get-Location) '.tools/cmake/cmake/data/bin') + ';' + $env:PATH
& cargo build --locked
if ($LASTEXITCODE -ne 0) { throw 'Rust build failed' }
& docker compose up -d sql-init kafka-init
if ($LASTEXITCODE -ne 0) { throw 'Docker initialization failed' }
$serviceStarted = $false
try { Invoke-WebRequest http://127.0.0.1:8080/health/live -TimeoutSec 2 | Out-Null } catch {
    New-Item -ItemType Directory -Force artifacts | Out-Null
    $service = Start-Process -FilePath (Join-Path (Get-Location) 'target/debug/dcs-log-writer.exe') -ArgumentList serve -WindowStyle Hidden -PassThru -RedirectStandardOutput artifacts/service.log -RedirectStandardError artifacts/service.err
    $service.Id | Set-Content artifacts/service.pid
    $serviceStarted = $true
}
$deadline = (Get-Date).AddSeconds(90)
$health = $null
do {
    try {
        $health = Invoke-RestMethod http://127.0.0.1:8080/health/ready -TimeoutSec 3
        if ($health.status -eq 'ready') { break }
    } catch { }
    Start-Sleep -Seconds 1
} while ((Get-Date) -lt $deadline)
if ($health.status -ne 'ready') { throw 'Service did not become ready; see artifacts/service.log' }
& python scripts/prove-api.py
if ($LASTEXITCODE -ne 0) { throw 'Live integration proof failed' }
if ($serviceStarted) { Write-Output 'Service remains running at http://127.0.0.1:8080; PID is in artifacts/service.pid' }
