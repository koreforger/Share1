#requires -Version 5.1
[CmdletBinding()]
param(
    [Parameter(Mandatory=$true)][System.Data.SqlClient.SqlConnectionStringBuilder]$ConnectionBuilder,
    [Parameter(Mandatory=$true)][string]$RegistrationFile,
    [switch]$Apply
)
$ErrorActionPreference='Stop'
$path=[IO.Path]::GetFullPath($RegistrationFile)
$info=Get-Item -LiteralPath $path
if($info.Length -gt 4MB){throw 'Contract registration exceeds 4MiB.'}
$sql=[IO.File]::ReadAllText($path,[Text.UTF8Encoding]::new($false,$true))
if(-not $sql.StartsWith('-- DCS contract registration v1;') -or $sql -match '(?im)^[\t ]*(USE\s|:|!!)' -or $sql -match '(?im)^[\t ]*GO[\t ]+\S'){throw 'Invalid generated contract registration.'}
if($ConnectionBuilder['Initial Catalog'] -in @('','master','model','msdb','tempdb')){throw 'An application database is required.'}
$hash=(Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash.ToLowerInvariant()
if(-not $Apply){return [PSCustomObject]@{State='preview';File=$path;Sha256=$hash}}
$connection=[System.Data.SqlClient.SqlConnection]::new($ConnectionBuilder.ConnectionString)
$transaction=$null
try{
    $connection.Open();$transaction=$connection.BeginTransaction()
    foreach($batch in [regex]::Split($sql,'(?im)^\s*GO\s*$')){
        if([string]::IsNullOrWhiteSpace($batch)){continue}
        $command=$connection.CreateCommand();$command.Transaction=$transaction;$command.CommandTimeout=300;$command.CommandText=$batch
        try{[void]$command.ExecuteNonQuery()}finally{$command.Dispose()}
    }
    $transaction.Commit()
    [PSCustomObject]@{State='registered';File=$path;Sha256=$hash}
}catch{
    if($transaction){try{$transaction.Rollback()}catch{}}
    throw 'Contract registration failed; transaction was rolled back or commit outcome must be verified. Driver details are withheld.'
}finally{
    if($transaction){$transaction.Dispose()};$connection.Dispose()
}
