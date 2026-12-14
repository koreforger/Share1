#requires -Version 5.1
param([ValidateRange(100000,100000000)][int]$WealthCount=33000000,[ValidateRange(1,1000000)][int]$GrowthCount=300000)
$ErrorActionPreference='Stop';Add-Type -AssemblyName System.Data
$root=Split-Path -Parent $PSScriptRoot;$run=[guid]::NewGuid().ToString('N')
$directory=Join-Path $root ('.local/sql-volume-'+$run);[void][IO.Directory]::CreateDirectory($directory)
$database='DcsVolumeTest_'+$run
$secure=ConvertTo-SecureString ((Get-Content -LiteralPath (Join-Path $root '.local/sql-password.dpapi') -Raw).Trim())
$credential=[PSCredential]::new('sa',$secure)
$builder=[Data.SqlClient.SqlConnectionStringBuilder]::new();$builder['Data Source']='127.0.0.1,11433';$builder['Initial Catalog']='master';$builder['User ID']='sa';$builder['Password']=$credential.GetNetworkCredential().Password;$builder['Encrypt']=$true;$builder['TrustServerCertificate']=$true
$master=[Data.SqlClient.SqlConnection]::new($builder.ConnectionString);$app=$null;$passed=$false;$cleanup=$false;$seedSeconds=$null
$saved=@{};foreach($name in @('DCS_TEST_SQL_VOLUME','DCS_TEST_VOLUME_WEALTH','DCS_TEST_VOLUME_GROWTH','DCS_TEST_VOLUME_OUTPUT')){$saved[$name]=[Environment]::GetEnvironmentVariable($name)}
function Execute($Client,[string]$Sql){$cmd=$Client.CreateCommand();$cmd.CommandTimeout=900;$cmd.CommandText=$Sql;try{[void]$cmd.ExecuteNonQuery()}finally{$cmd.Dispose()}}
try {
    if((Get-PSDrive -Name ([IO.Path]::GetPathRoot($root).Substring(0,1))).Free -lt 10GB){throw 'Volume fixture requires at least10GiB host free space.'}
    $master.Open();Execute $master "CREATE DATABASE [$database]";Execute $master "ALTER DATABASE [$database] SET ALLOW_SNAPSHOT_ISOLATION ON; ALTER DATABASE [$database] SET RECOVERY SIMPLE; ALTER DATABASE [$database] SET COMPATIBILITY_LEVEL=160"
    $builder['Initial Catalog']=$database
    & (Join-Path $PSScriptRoot 'sql/Invoke-DcsMigration.ps1') -ConnectionBuilder $builder -MigrationDirectory (Join-Path $root 'sql/migrations') -Apply | Out-Null
    $registration=Join-Path $directory 'registration.sql'
    Push-Location $root
    try {
        & cargo run --locked --bin contract-gen -- --sql-registration contracts/datasets.json $registration
        if($LASTEXITCODE -ne 0){throw 'Volume contract registration generation failed.'}
        & (Join-Path $PSScriptRoot 'sql/Invoke-DcsContractRegistration.ps1') -ConnectionBuilder $builder -RegistrationFile $registration -Apply | Out-Null
        $app=[Data.SqlClient.SqlConnection]::new($builder.ConnectionString);$app.Open();$clock=[Diagnostics.Stopwatch]::StartNew()
        # Bounded100k-row transactions keep synthetic provisioning log/memory bounded.
        Execute $app ("DECLARE @at bigint=1,@last bigint; WHILE @at<=$WealthCount BEGIN SET @last=IIF(@at+99999>$WealthCount,$WealthCount,@at+99999); INSERT dcs.WealthClients(AccountNumber) SELECT value*2 FROM GENERATE_SERIES(@at,@last,CONVERT(bigint,1)) OPTION(MAXDOP 1); SET @at=@last+1; CHECKPOINT; END; INSERT dcs.PaymentFrequency SELECT value*2,1,value,0,1,'00112233-4455-6677-8899-aabbccddeeff' FROM GENERATE_SERIES(1,10000); INSERT dcs.GeoLocations SELECT CONVERT(float,-50+(value%100000)/1000.0),CONVERT(float,-100+(value/100000)/1000.0),CONVERT(bit,value%2) FROM GENERATE_SERIES(1,500000) OPTION(MAXDOP 1)")
        $seedSeconds=$clock.Elapsed.TotalSeconds;$app.Dispose();$app=$null
        Write-Output ('Seeded '+$WealthCount+' wealth/500000 geo/10000 payments in '+$seedSeconds+'s')
        $env:DCS_TEST_SQL_VOLUME=$builder.ConnectionString;$env:DCS_TEST_VOLUME_WEALTH=[string]$WealthCount;$env:DCS_TEST_VOLUME_GROWTH=[string]$GrowthCount;$env:DCS_TEST_VOLUME_OUTPUT=$directory
        & cargo test --locked --test sql_volume -- --ignored --nocapture
        if($LASTEXITCODE -ne 0){throw 'SQL volume extraction/isolation proof failed.'}
        $passed=$true
    }finally{Pop-Location}
}finally {
    foreach($name in $saved.Keys){[Environment]::SetEnvironmentVariable($name,$saved[$name])}
    if($app){$app.Dispose()};[Data.SqlClient.SqlConnection]::ClearAllPools()
    try {if($master.State -eq 'Open'){
        if($database -notmatch '^DcsVolumeTest_[a-f0-9]{32}$'){throw 'Invalid fixture ownership.'}
        Execute $master "IF DB_ID(N'$database') IS NOT NULL BEGIN ALTER DATABASE [$database] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [$database]; END";$cleanup=$true
    }}finally{
        $master.Dispose();$builder.Clear()
        [ordered]@{Passed=($passed -and $cleanup);OwnedDatabaseRemoved=$cleanup;WealthRows=$WealthCount;GrowthRows=$GrowthCount;SeedSeconds=$seedSeconds;ProductionQualified=$false;Utc=[DateTime]::UtcNow.ToString('o')}|ConvertTo-Json|Set-Content -LiteralPath (Join-Path $directory 'result.json') -Encoding UTF8
        Write-Output ('Evidence: '+$directory)
    }
}
if(-not $passed -or -not $cleanup){throw 'SQL volume qualification failed.'}
