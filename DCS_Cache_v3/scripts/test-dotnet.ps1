param(
    [int]$Port = 17197,
    [switch]$NoBuild,
    [string]$ServerExecutable,
    [ValidateSet('net8.0','net10.0')][string]$Framework='net10.0'
)
$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
if(-not $ServerExecutable){$ServerExecutable=Join-Path $projectRoot 'target/release/dcs-cache-service.exe'}
$oldResolver = $env:MSBuildEnableWorkloadResolver
$env:MSBuildEnableWorkloadResolver = 'false'
$process = $null
$logPrefix = Join-Path ([System.IO.Path]::GetTempPath()) "dcs-dotnet-$([guid]::NewGuid())"
$snapshotRoot=Join-Path $projectRoot ".local/test-snapshots-$([guid]::NewGuid().ToString('N'))"
$savedDcs=@{};foreach($entry in Get-ChildItem Env:DCS_*){$savedDcs[$entry.Name]=$entry.Value;[Environment]::SetEnvironmentVariable($entry.Name,$null)}
try {
    if (-not $NoBuild) {
        Push-Location $projectRoot
        try {
            cargo test --all-targets
            if ($LASTEXITCODE -ne 0) { throw 'Rust tests or generated C# drift check failed' }
            cargo build --release
            if ($LASTEXITCODE -ne 0) { throw 'Rust release build failed' }
        } finally { Pop-Location }
    }
    $base = "http://127.0.0.1:$Port"
    $process = Start-Process -FilePath $ServerExecutable -ArgumentList @('--listen', "127.0.0.1:$Port", '--data-dir', 'data','--snapshot-root',('"'+$snapshotRoot+'"'),'--refresh-seconds','0') -WorkingDirectory $projectRoot -WindowStyle Hidden -PassThru -RedirectStandardOutput "$logPrefix.out" -RedirectStandardError "$logPrefix.err"
    $ready = $false
    for ($attempt = 0; $attempt -lt 50; $attempt++) {
        if ($process.HasExited) { throw "Service exited: $(Get-Content -LiteralPath "$logPrefix.err" -Raw)" }
        try {
            $health = Invoke-RestMethod "$base/health/ready" -TimeoutSec 1
            if ($health.status -eq 'ready') { $ready = $true; break }
        } catch { Start-Sleep -Milliseconds 100 }
    }
    if (-not $ready) { throw 'Service did not become ready' }
    dotnet run --project (Join-Path $projectRoot 'dotnet/Dcs.MemLib.Tests') -c Release --framework $Framework ("-p:DcsExecutableFramework="+$Framework) -- --service "$base/" --snapshots $snapshotRoot
    if ($LASTEXITCODE -ne 0) { throw 'C# tests failed' }
} finally {
    if ($null -ne $process -and -not $process.HasExited) { Stop-Process -Id $process.Id; $process.WaitForExit() }
    $env:MSBuildEnableWorkloadResolver = $oldResolver
    foreach($entry in Get-ChildItem Env:DCS_*){[Environment]::SetEnvironmentVariable($entry.Name,$null)}
    foreach($name in $savedDcs.Keys){[Environment]::SetEnvironmentVariable($name,$savedDcs[$name])}
    Remove-Item -LiteralPath "$logPrefix.out", "$logPrefix.err" -ErrorAction SilentlyContinue
    if(Test-Path -LiteralPath $snapshotRoot){$resolved=[IO.Path]::GetFullPath($snapshotRoot);$allowed=[IO.Path]::GetFullPath((Join-Path $projectRoot '.local'))+[IO.Path]::DirectorySeparatorChar;if(-not $resolved.StartsWith($allowed,[StringComparison]::OrdinalIgnoreCase)){throw 'Invalid test cleanup path'};Remove-Item -LiteralPath $resolved -Recurse -Force}
}
