$ErrorActionPreference='Stop'
$root=Split-Path -Parent $PSScriptRoot
& (Join-Path $PSScriptRoot 'start-sql.ps1')
# Development provisioning only. Production migrations never create/alter databases.
docker exec dcs-cache-v3-sql bash -c 'export SQLCMDPASSWORD="$MSSQL_SA_PASSWORD"; /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -b -Q "IF DB_ID(''DcsCache'') IS NULL CREATE DATABASE DcsCache;" -Q "ALTER DATABASE DcsCache SET ALLOW_SNAPSHOT_ISOLATION ON;"'
if($LASTEXITCODE -ne 0){throw 'Development database provisioning failed'}
Add-Type -AssemblyName System.Data
$secure=ConvertTo-SecureString ((Get-Content -LiteralPath (Join-Path $root '.local/sql-password.dpapi') -Raw).Trim())
$credential=[PSCredential]::new('sa',$secure)
$builder=[System.Data.SqlClient.SqlConnectionStringBuilder]::new()
$builder['Data Source']='127.0.0.1,11433';$builder['Initial Catalog']='DcsCache';$builder['User ID']='sa';$builder['Password']=$credential.GetNetworkCredential().Password;$builder['Encrypt']=$true;$builder['TrustServerCertificate']=$true
try{
    & (Join-Path $PSScriptRoot 'sql/Invoke-DcsMigration.ps1') -ConnectionBuilder $builder -MigrationDirectory (Join-Path $root 'sql/migrations') -Apply
    $registration=Join-Path $root '.local/development-contract-registration.sql'
    Push-Location $root
    try{
        cargo run --bin contract-gen -- --sql-registration contracts/datasets.json $registration
        if($LASTEXITCODE -ne 0){throw 'Development contract generation failed.'}
    }finally{Pop-Location}
    & (Join-Path $PSScriptRoot 'sql/Invoke-DcsContractRegistration.ps1') -ConnectionBuilder $builder -RegistrationFile $registration -Apply
    $connection=[System.Data.SqlClient.SqlConnection]::new($builder.ConnectionString)
    try{
        $connection.Open();$command=$connection.CreateCommand();$command.CommandText=([IO.File]::ReadAllText((Join-Path $root 'sql/development-seed.sql')) -replace '(?im)^\s*GO\s*$','');$command.CommandTimeout=60
        try{[void]$command.ExecuteNonQuery()}finally{$command.Dispose()}
    }finally{$connection.Dispose()}
}finally{$builder.Clear()}
Write-Output 'Development schema is migrated; tiny source fixtures are separately seeded.'
