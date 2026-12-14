param(
    [int]$Port = 17196,
    [switch]$NoBuild
)
$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
if (-not $NoBuild) {
    Push-Location $projectRoot
    try {
        cargo build --release
        if ($LASTEXITCODE -ne 0) { throw 'Release build failed' }
    } finally { Pop-Location }
}
$exe = Join-Path $projectRoot 'target/release/dcs-cache-service.exe'
$base = "http://127.0.0.1:$Port"
$logPrefix = Join-Path ([System.IO.Path]::GetTempPath()) "dcs-smoke-$([guid]::NewGuid())"
$oldToken = $env:DCS_ADMIN_TOKEN
$process = $null
$snapshotRoot=Join-Path $projectRoot ('.local/smoke-'+[guid]::NewGuid().ToString('N'))
try {
    $env:DCS_ADMIN_TOKEN = [guid]::NewGuid().ToString('N')
    $process = Start-Process -FilePath $exe -ArgumentList @('--listen', "127.0.0.1:$Port", '--data-dir', 'data','--snapshot-root',('"'+$snapshotRoot+'"'),'--refresh-seconds','0') -WorkingDirectory $projectRoot -WindowStyle Hidden -PassThru -RedirectStandardOutput "$logPrefix.out" -RedirectStandardError "$logPrefix.err"
    $ready = $false
    for ($attempt = 0; $attempt -lt 50; $attempt++) {
        if ($process.HasExited) { throw "Service exited: $(Get-Content -LiteralPath "$logPrefix.err" -Raw)" }
        try {
            $health = Invoke-RestMethod "$base/health/ready" -TimeoutSec 1
            if ($health.status -eq 'ready') { $ready = $true; break }
        } catch { Start-Sleep -Milliseconds 100 }
    }
    if (-not $ready) { throw 'Service did not become ready' }
    $wealth = Invoke-RestMethod "$base/v1/wealth-clients/10000000001/exists"
    if ($wealth.status -ne 'found') { throw 'Wealth lookup failed' }
    $payment = Invoke-RestMethod "$base/v1/payment-frequency/10000000001"
    if ($payment.value.payments_in_window -ne 12) { throw 'Payment fetch failed' }
    $geo = Invoke-RestMethod "$base/v1/geo-locations/is-close-to?latitude=-26.2041&longitude=28.0473&distance_metres=500"
    if ($geo.status -ne 'found') { throw 'Spatial lookup failed' }
    $body = @{ operations = @(
        @{ operation = 'wealth_clients_exists'; account_number = [long]10000000001 },
        @{ operation = 'payment_frequency_fetch'; account_number = [long]10000000001 },
        @{ operation = 'wealth_clients_exists'; account_number = [long]-1 }
    ) } | ConvertTo-Json -Depth 5
    $batch = Invoke-RestMethod "$base/v1/lookups" -Method Post -ContentType application/json -Body $body
    if ($batch.results.Count -ne 3 -or $batch.results[2].status -ne 'not_found') { throw 'Mixed batch failed' }
    $reload = Invoke-RestMethod "$base/v1/admin/reload" -Method Post -Headers @{ Authorization = "Bearer $env:DCS_ADMIN_TOKEN" }
    if ($reload.generation -ne 2) { throw 'Reload failed' }
    Write-Output 'PASS: real HTTP health, wealth, payment, spatial, mixed batch and authenticated reload.'
} finally {
    if ($null -ne $process -and -not $process.HasExited) { Stop-Process -Id $process.Id; $process.WaitForExit() }
    $env:DCS_ADMIN_TOKEN = $oldToken
    Remove-Item -LiteralPath "$logPrefix.out", "$logPrefix.err" -ErrorAction SilentlyContinue
}
