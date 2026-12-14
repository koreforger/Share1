# Internal migration engine. The production entry point enforces validated TLS.
# The development helper explicitly supplies its isolated Docker configuration.
#requires -Version 5.1
param(
    [Parameter(Mandatory=$true)][System.Data.SqlClient.SqlConnectionStringBuilder]$ConnectionBuilder,
    [Parameter(Mandatory=$true)][string]$MigrationDirectory,
    [ValidateRange(5,3600)][int]$CommandTimeoutSeconds=300,
    [switch]$Apply
)
$ErrorActionPreference='Stop'
$ConnectionBuilder=[System.Data.SqlClient.SqlConnectionStringBuilder]::new($ConnectionBuilder.ConnectionString)
$manifest=Get-Content -LiteralPath (Join-Path $MigrationDirectory 'manifest.json') -Raw | ConvertFrom-Json
if($manifest.format_version -ne 1 -or @($manifest.migrations).Count -eq 0){throw 'Invalid migration manifest.'}
$migrations=@();$expected=1
foreach($entry in $manifest.migrations){
    if($entry.version -ne $expected -or $entry.file -notmatch '^\d{3}-[a-z0-9-]+\.sql$'){throw 'Migration versions must be ordered and contiguous, with simple SQL filenames.'}
    $path=Join-Path $MigrationDirectory $entry.file
    $bytes=[IO.File]::ReadAllBytes($path)
    if($bytes.Length -gt 4194304){throw 'Migration exceeds4MiB.'}
    $sha=[Security.Cryptography.SHA256]::Create()
    try{$hash=([BitConverter]::ToString($sha.ComputeHash($bytes))).Replace('-','').ToLowerInvariant()}finally{$sha.Dispose()}
    $text=[Text.UTF8Encoding]::new($false,$true).GetString($bytes).TrimStart([char]0xfeff)
    if($text -match '(?im)^\s*(USE\s|:|GO\s+\d|CREATE\s+DATABASE|ALTER\s+DATABASE)'){throw 'Migration contains forbidden database/sqlcmd/batch directives.'}
    $migrations+=@{Version=$expected;File=$entry.file;Hash=$hash;Batches=@([regex]::Split($text,'(?im)^\s*GO\s*(?:--[^\r\n]*)?$'))}
    $expected++
}
$connection=New-Object System.Data.SqlClient.SqlConnection($ConnectionBuilder.ConnectionString)
$transaction=$null
function Invoke-Sql([string]$Text,[hashtable]$Parameters=@{},[switch]$Scalar){
    $command=$connection.CreateCommand();$command.CommandText=$Text;$command.CommandTimeout=$CommandTimeoutSeconds
    if($transaction){$command.Transaction=$transaction}
    foreach($name in $Parameters.Keys){[void]$command.Parameters.AddWithValue($name,$Parameters[$name])}
    try{if($Scalar){return $command.ExecuteScalar()}else{[void]$command.ExecuteNonQuery()}}finally{$command.Dispose()}
}
try{
    $connection.Open()
    if((Invoke-Sql 'SELECT snapshot_isolation_state FROM sys.databases WHERE database_id=DB_ID()' -Scalar) -ne 1){throw 'Database must already have ALLOW_SNAPSHOT_ISOLATION ON.'}
    if(-not $Apply){
        # Read-only preview: no lock, ledger or source/control-table writes.
        $ledger=Invoke-Sql "SELECT CASE WHEN OBJECT_ID('dbo.DcsCacheMigrations','U') IS NULL THEN 0 ELSE 1 END" -Scalar
        if($ledger -and [int](Invoke-Sql 'SELECT ISNULL(MAX(Version),0) FROM dbo.DcsCacheMigrations' -Scalar) -ge $expected){throw 'Database schema is newer than this migration bundle; refusing downgrade.'}
        foreach($migration in $migrations){
            $applied=$null
            if($ledger){$applied=Invoke-Sql 'SELECT Sha256 FROM dbo.DcsCacheMigrations WHERE Version=@version' @{'@version'=$migration.Version} -Scalar}
            if($applied -and $applied -ne $migration.Hash){throw 'Applied migration checksum differs; restore the immutable migration file.'}
            [PSCustomObject]@{Version=$migration.Version;File=$migration.File;Sha256=$migration.Hash;State=$(if($applied){'applied'}else{'pending'});Applied=$false}
        }
        return
    }
    $transaction=$connection.BeginTransaction()
    Invoke-Sql "SET XACT_ABORT ON; DECLARE @result int; EXEC @result=sys.sp_getapplock @Resource=N'DcsCacheSchemaMigration',@LockMode='Exclusive',@LockOwner='Transaction',@LockTimeout=15000; IF @result<0 THROW 51090,'Migration lock unavailable',1;"
    Invoke-Sql "IF OBJECT_ID('dbo.DcsCacheMigrations','U') IS NULL CREATE TABLE dbo.DcsCacheMigrations(Version int NOT NULL PRIMARY KEY,FileName nvarchar(200) NOT NULL,Sha256 char(64) NOT NULL,AppliedUtc datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME());"
    $latest=[int](Invoke-Sql 'SELECT ISNULL(MAX(Version),0) FROM dbo.DcsCacheMigrations' -Scalar)
    if($latest -ge $expected){throw 'Database schema is newer than this migration bundle; refusing downgrade.'}
    $results=@()
    foreach($migration in $migrations){
        $applied=Invoke-Sql 'SELECT Sha256 FROM dbo.DcsCacheMigrations WHERE Version=@version' @{'@version'=$migration.Version} -Scalar
        if($applied){if($applied -ne $migration.Hash){throw 'Applied migration checksum differs; restore the immutable migration file.'}}
        else{
            if($migration.Version -ne $latest+1){throw 'Database migration history has a gap.'}
            foreach($batch in $migration.Batches){if(-not [string]::IsNullOrWhiteSpace($batch)){Invoke-Sql $batch}}
            Invoke-Sql 'INSERT dbo.DcsCacheMigrations(Version,FileName,Sha256) VALUES(@version,@file,@hash)' @{'@version'=$migration.Version;'@file'=$migration.File;'@hash'=$migration.Hash}
            $latest=$migration.Version
        }
        $results+=[PSCustomObject]@{Version=$migration.Version;File=$migration.File;Sha256=$migration.Hash;State=$(if($applied){'applied'}else{'migrated'});Applied=$true}
    }
    $transaction.Commit();$transaction.Dispose();$transaction=$null
    $results
}catch{
    if($transaction){try{$transaction.Rollback()}catch{}}
    # Never echo driver exception text, connection values or SQL source payloads.
    throw 'SQL migration failed; no successful migration commit was reported. Check schema/TLS/permissions/history with the database operator.'
}finally{if($transaction){$transaction.Dispose()};$connection.Dispose();$ConnectionBuilder.Clear()}
