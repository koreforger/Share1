param(
    [int]$Port = 17198,
    [int]$WealthCount = 1000000,
    [int]$PaymentCount = 10000,
    [int]$GeoCount = 10000,
    [string]$Concurrency = '1,8,32',
    [int]$BatchSize = 10,
    [double]$Duration = 15,
    [double]$Warmup = 3,
    [double]$Rate = 0,
    [string]$Workload = 'mixed',
    [string]$Distribution = 'uniform',
    [ValidateSet('rest','mmap','auto')][string]$Transport='rest',
    [ValidateSet('json','binary')][string]$Protocol='json',
    [ValidateSet('batch','direct')][string]$Style='batch',
    [double]$ReloadEvery=0,
    [switch]$RefreshBeforeTest,
    [double]$HitRatio = .5,
    [string]$OutputDir = '',
    [switch]$NoBuild
)
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$oldResolver = $env:MSBuildEnableWorkloadResolver
$env:MSBuildEnableWorkloadResolver = 'false'
$oldAdminToken=$env:DCS_ADMIN_TOKEN
if(-not $env:DCS_ADMIN_TOKEN){$env:DCS_ADMIN_TOKEN=[Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32))}
$server = $null
$stamp = Get-Date -Format 'yyyyMMdd-HHmmss-fff'
if (-not $OutputDir) { $OutputDir = Join-Path $root "benchmarks/results/$stamp" }
$OutputDir = [IO.Path]::GetFullPath($OutputDir)
$dataDir = Join-Path $root "benchmarks/data-sparse-$WealthCount-$PaymentCount-$GeoCount"
$app = Join-Path $root 'dotnet/Dcs.MemLib.Sample/bin/Release/net10.0/Dcs.MemLib.Sample.dll'
$invariant = [Globalization.CultureInfo]::InvariantCulture
try {
    Push-Location $root
    try {
        if (-not $NoBuild) {
            cargo build --release
            if ($LASTEXITCODE -ne 0) { throw 'Rust release build failed' }
            dotnet build dotnet/Dcs.Cache.sln -c Release --nologo
            if ($LASTEXITCODE -ne 0) { throw 'C# release build failed' }
        }
        $manifestPath = Join-Path $dataDir 'workload.json'
        if (-not (Test-Path -LiteralPath $manifestPath)) {
            dotnet $app prepare-data --data-dir $dataDir --wealth-count $WealthCount --payment-count $PaymentCount --geo-count $GeoCount
            if ($LASTEXITCODE -ne 0) { throw 'Dataset generation failed' }
        }
        $manifest = Get-Content -LiteralPath $manifestPath -Raw | ConvertFrom-Json
        if ($manifest.Kind -ne 'generated' -or $manifest.AccountStride -ne 2 -or $manifest.WealthCount -ne $WealthCount -or $manifest.PaymentCount -ne $PaymentCount -or $manifest.GeoCount -ne $GeoCount) { throw 'Existing data manifest does not match requested counts' }
        New-Item -ItemType Directory -Path $OutputDir -Force | Out-Null
        $exe = Join-Path $root 'target/release/dcs-cache-service.exe'
        $base = "http://127.0.0.1:$Port"
        $probe = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, $Port)
        try { $probe.Start() } finally { $probe.Stop() }
        $launch = [Diagnostics.Stopwatch]::StartNew()
        $snapshotRoot=Join-Path $dataDir 'snapshots-v3'
        $startupPrivate=0L
        # Quote the directory as one Windows native argument, including paths with spaces.
        $server = Start-Process -FilePath $exe -ArgumentList @('--listen', "127.0.0.1:$Port", '--data-dir', ('"' + $dataDir + '"'),'--snapshot-root',('"'+$snapshotRoot+'"'),'--refresh-seconds','0') -WorkingDirectory $root -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $OutputDir 'server.log') -RedirectStandardError (Join-Path $OutputDir 'server.err.log')
        $ready = $false
        while ($launch.Elapsed.TotalSeconds -lt 300) {
            if ($server.HasExited) { throw 'Service exited during startup; see server logs' }
            $server.Refresh();$startupPrivate=[Math]::Max($startupPrivate,$server.PrivateMemorySize64)
            try {
                $health = Invoke-RestMethod "$base/health/ready" -TimeoutSec 1
                if ($health.status -eq 'ready') { $ready = $true; break }
            } catch { Start-Sleep -Milliseconds 200 }
        }
        if (-not $ready) { throw 'Service startup exceeded 300 seconds' }
        if ($server.HasExited) { throw 'Started service exited; another listener may have answered health' }
        $launch.Stop()
        $rebuildSeconds=$null
        if($RefreshBeforeTest){$rebuild=[Diagnostics.Stopwatch]::StartNew();Invoke-RestMethod "$base/v1/admin/reload" -Method Post -Headers @{Authorization="Bearer $env:DCS_ADMIN_TOKEN"} -TimeoutSec 300 | Out-Null;$rebuild.Stop();$rebuildSeconds=$rebuild.Elapsed.TotalSeconds}
        @{
            StartedLocal = (Get-Date).ToString('o'); StartupSeconds = $launch.Elapsed.TotalSeconds
            ServerExecutableSha256 = (Get-FileHash -LiteralPath $exe -Algorithm SHA256).Hash
            ClientExecutableSha256 = (Get-FileHash -LiteralPath $app -Algorithm SHA256).Hash
            LibrarySha256 = (Get-FileHash -LiteralPath (Join-Path (Split-Path $app) 'Dcs.MemLib.dll') -Algorithm SHA256).Hash
            Dataset = $manifest; DataBytes = (Get-ChildItem -LiteralPath $dataDir -File | Measure-Object Length -Sum).Sum
            CoLocated = $true; Health = $health
            StartupPeakWorkingSetBytes=$server.PeakWorkingSet64;StartupSampledPeakPrivateBytes=$startupPrivate;SnapshotRoot=$snapshotRoot
            ExplicitRebuildSeconds=$rebuildSeconds
        } | ConvertTo-Json -Depth 10 | Set-Content -LiteralPath (Join-Path $OutputDir 'launch.json')
        Write-Output "Server ready in $($launch.Elapsed.TotalSeconds.ToString('F2', $invariant))s; starting stress test."
        dotnet $app query --url "$base/" --transport $Transport --protocol $Protocol --snapshot-root $snapshotRoot | Set-Content -LiteralPath (Join-Path $OutputDir 'query.json')
        if ($LASTEXITCODE -ne 0) { throw 'Console query failed' }
        dotnet $app stress --url "$base/" --transport $Transport --protocol $Protocol --style $Style --snapshot-root $snapshotRoot --reload-every $ReloadEvery.ToString($invariant) --manifest $manifestPath --server-pid $server.Id --concurrency $Concurrency --batch-size $BatchSize --duration $Duration.ToString($invariant) --warmup $Warmup.ToString($invariant) --rate $Rate.ToString($invariant) --workload $Workload --distribution $Distribution --hit-ratio $HitRatio.ToString($invariant) --output (Join-Path $OutputDir 'stress.json')
        if ($LASTEXITCODE -ne 0) { throw "Stress test failed (exit $LASTEXITCODE); inspect stress.json" }
        Write-Output "Reports saved to $OutputDir"
    } finally { Pop-Location }
} finally {
    if ($null -ne $server -and -not $server.HasExited) { Stop-Process -Id $server.Id; $server.WaitForExit() }
    $env:MSBuildEnableWorkloadResolver = $oldResolver
    $env:DCS_ADMIN_TOKEN=$oldAdminToken
}
