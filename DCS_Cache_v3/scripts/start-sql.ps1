param([string]$Name = 'dcs-cache-v3-sql', [int]$Port = 11433)
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$private = Join-Path $root '.local'
New-Item -ItemType Directory -Path $private -Force | Out-Null
$secretFile = Join-Path $private 'sql-password.dpapi'
if (Test-Path -LiteralPath $secretFile) { $secure = ConvertTo-SecureString ((Get-Content -LiteralPath $secretFile -Raw).Trim()) }
else {
    $password = 'Dcs!' + [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(24))
    $secure = ConvertTo-SecureString $password -AsPlainText -Force
    $secure | ConvertFrom-SecureString | Set-Content -LiteralPath $secretFile
}
$credential = [PSCredential]::new('sa', $secure)
$old = $env:MSSQL_SA_PASSWORD
try {
    $env:MSSQL_SA_PASSWORD = $credential.GetNetworkCredential().Password
    $existing = docker ps -a --filter "name=^/$Name$" --format '{{.Names}}'
    if ($existing) { docker start $Name | Out-Null }
    else {
        docker run --name $Name --memory 3g -e ACCEPT_EULA=Y -e MSSQL_PID=Developer -e MSSQL_MEMORY_LIMIT_MB=2048 -e MSSQL_SA_PASSWORD -p "127.0.0.1:${Port}:1433" -d mcr.microsoft.com/mssql/server:2022-latest | Out-Null
        if ($LASTEXITCODE -ne 0) { throw 'SQL container start failed' }
    }
    $ready = $false
    for ($attempt = 0; $attempt -lt 90; $attempt++) {
        docker exec $Name bash -c 'export SQLCMDPASSWORD="$MSSQL_SA_PASSWORD"; /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -b -Q "SELECT 1"' *> $null
        if ($LASTEXITCODE -eq 0) { $ready = $true; break }
        Start-Sleep -Seconds 1
    }
    if (-not $ready) { throw 'SQL did not become ready' }
    Write-Output "SQL Server ready: localhost,$Port (container $Name); credential is DPAPI-protected under .local."
} finally { $env:MSSQL_SA_PASSWORD = $old }
