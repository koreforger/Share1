param([int]$Port=7196,[string]$Node='cache-1',[string]$SnapshotRoot='', [string]$Peers='', [switch]$DebugBuild,[string]$ServiceExecutable='')
$ErrorActionPreference='Stop'
$root=Split-Path -Parent $PSScriptRoot
$secret=ConvertTo-SecureString ((Get-Content -LiteralPath (Join-Path $root '.local/sql-password.dpapi') -Raw).Trim())
$credential=[PSCredential]::new('sa',$secret)
$tokenFile=Join-Path $root '.local/admin-token.dpapi'
if(-not $env:DCS_ADMIN_TOKEN){
    if(Test-Path -LiteralPath $tokenFile){$tokenSecure=ConvertTo-SecureString ((Get-Content -LiteralPath $tokenFile -Raw).Trim())}
    else{$tokenSecure=ConvertTo-SecureString ([Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32))) -AsPlainText -Force;$tokenSecure|ConvertFrom-SecureString|Set-Content -LiteralPath $tokenFile}
    $env:DCS_ADMIN_TOKEN=([PSCredential]::new('admin',$tokenSecure)).GetNetworkCredential().Password
}
if(-not $env:DCS_REPLICATION_TOKEN){$env:DCS_REPLICATION_TOKEN=$env:DCS_ADMIN_TOKEN}
$env:DCS_SQL_CONNECTION="Server=tcp:127.0.0.1,11433;Database=DcsCache;User ID=sa;Password=$($credential.GetNetworkCredential().Password);Encrypt=true;TrustServerCertificate=true"
if(-not $SnapshotRoot){$SnapshotRoot=Join-Path $root ".local/snapshots-$Node"}
$mode=if($DebugBuild){'debug'}else{'release'}
if(-not $ServiceExecutable){$ServiceExecutable=Join-Path $root "target/$mode/dcs-cache-service.exe";if(-not (Test-Path -LiteralPath $ServiceExecutable)){$ServiceExecutable=Join-Path $root 'server/dcs-cache-service.exe'}}
$arguments=@('--listen',"127.0.0.1:$Port",'--node-id',$Node,'--snapshot-root',$SnapshotRoot,'--advertise-url',"http://127.0.0.1:$Port",'--refresh-seconds','300')
if($Peers){$arguments+=@('--peers',$Peers)}
& $ServiceExecutable @arguments
exit $LASTEXITCODE
