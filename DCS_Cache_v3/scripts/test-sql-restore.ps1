#requires -Version 5.1
$ErrorActionPreference='Stop';Add-Type -AssemblyName System.Data
$root=Split-Path -Parent $PSScriptRoot;$run=[guid]::NewGuid().ToString('N')
$directory=Join-Path $root ('.local/sql-restore-'+$run);[void][IO.Directory]::CreateDirectory($directory)
$database='DcsRestoreTest_'+$run;$copy='DcsRestoreCopy_'+$run
$secure=ConvertTo-SecureString ((Get-Content -LiteralPath (Join-Path $root '.local/sql-password.dpapi') -Raw).Trim())
$credential=[PSCredential]::new('sa',$secure)
$builder=[Data.SqlClient.SqlConnectionStringBuilder]::new();$builder['Data Source']='127.0.0.1,11433';$builder['Initial Catalog']='master';$builder['User ID']='sa';$builder['Password']=$credential.GetNetworkCredential().Password;$builder['Encrypt']=$true;$builder['TrustServerCertificate']=$true
$master=[Data.SqlClient.SqlConnection]::new($builder.ConnectionString);$passed=$false;$cleanup=$false
$old=$env:DCS_TEST_SQL_RESTORE;$oldDatabase=$env:DCS_TEST_SQL_RESTORE_DATABASE
function Execute([string]$Sql){$cmd=$master.CreateCommand();$cmd.CommandTimeout=120;$cmd.CommandText=$Sql;try{[void]$cmd.ExecuteNonQuery()}finally{$cmd.Dispose()}}
try {
    $master.Open();Execute "CREATE DATABASE [$database]";Execute "ALTER DATABASE [$database] SET ALLOW_SNAPSHOT_ISOLATION ON"
    $builder['Initial Catalog']=$database
    & (Join-Path $PSScriptRoot 'sql/Invoke-DcsMigration.ps1') -ConnectionBuilder $builder -MigrationDirectory (Join-Path $root 'sql/migrations') -Apply | Out-Null
    $registration=Join-Path $directory 'registration.sql'
    Push-Location $root
    try {
        & cargo run --locked --bin contract-gen -- --sql-registration contracts/datasets.json $registration
        if($LASTEXITCODE -ne 0){throw 'Restore fixture registration generation failed.'}
        & (Join-Path $PSScriptRoot 'sql/Invoke-DcsContractRegistration.ps1') -ConnectionBuilder $builder -RegistrationFile $registration -Apply | Out-Null
        $env:DCS_TEST_SQL_RESTORE=$builder.ConnectionString;$env:DCS_TEST_SQL_RESTORE_DATABASE=$database
        & cargo test --locked --test sql_restore -- --ignored --nocapture
        if($LASTEXITCODE -ne 0){throw 'Restore proof failed.'}
        $passed=$true
    }finally{Pop-Location}
}finally {
    $env:DCS_TEST_SQL_RESTORE=$old;$env:DCS_TEST_SQL_RESTORE_DATABASE=$oldDatabase
    [Data.SqlClient.SqlConnection]::ClearAllPools()
    try {
        if($master.State -eq 'Open'){
            foreach($name in @($copy,$database)){
                if($name -notmatch '^DcsRestore(Test|Copy)_[a-f0-9]{32}$'){throw 'Invalid fixture ownership.'}
                Execute "IF DB_ID(N'$name') IS NOT NULL BEGIN ALTER DATABASE [$name] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [$name]; END"
            }
            # Exact owned synthetic backup path only; no enumeration or wildcard deletion.
            & docker exec dcs-cache-v3-sql rm -f -- ('/var/opt/mssql/data/'+$database+'.bak')
            if($LASTEXITCODE -ne 0){throw 'Owned backup cleanup failed.'}
            $cleanup=$true
        }
    }finally {
        $master.Dispose();$builder.Clear()
        [ordered]@{Passed=($passed -and $cleanup);WorkloadPassed=$passed;OwnedDatabasesAndBackupRemoved=$cleanup;ProductionQualified=$false;Utc=[DateTime]::UtcNow.ToString('o');Checks=@('actual backup checksum/verify and isolated restore','DBCC integrity','persisted checkpoint rejects lower reservation high water','writes suspended and checkpoint unchanged','acknowledged post-backup mutation gap visible','missing checkpoint limitation demonstrated','explicit new cluster identity uses fresh roots')}|ConvertTo-Json -Depth 5|Set-Content -LiteralPath (Join-Path $directory 'result.json') -Encoding UTF8
        Write-Output ('Evidence: '+$directory)
    }
}
if(-not $passed -or -not $cleanup){throw 'SQL restore qualification failed.'}
