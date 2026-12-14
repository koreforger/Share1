#requires -Version 5.1
[CmdletBinding()]
param([switch]$SkipRustIntegration)
$ErrorActionPreference='Stop'
Add-Type -AssemblyName System.Data
$root=Split-Path -Parent $PSScriptRoot
$run=[guid]::NewGuid().ToString('N')
$evidence=Join-Path $root ('.local/sql-migration-test-'+$run)
[void](New-Item -ItemType Directory -Path $evidence)
$database='DcsMigrationTest_'+$run;$login='DcsMigrationRuntime_'+$run
$secure=ConvertTo-SecureString ((Get-Content -LiteralPath (Join-Path $root '.local/sql-password.dpapi') -Raw).Trim())
$credential=[PSCredential]::new('sa',$secure)
$admin=[System.Data.SqlClient.SqlConnectionStringBuilder]::new()
$admin['Data Source']='127.0.0.1,11433';$admin['Initial Catalog']='master';$admin['User ID']='sa';$admin['Password']=$credential.GetNetworkCredential().Password;$admin['Encrypt']=$true;$admin['TrustServerCertificate']=$true
$connection=[System.Data.SqlClient.SqlConnection]::new($admin.ConnectionString)
$app=$null;$runtime=$null;$results=New-Object 'System.Collections.Generic.List[object]'
$created=$false;$createdLogin=$false;$databaseRemoved=$false;$loginRemoved=$false;$failure=$null;$oldSql=$env:DCS_TEST_SQL;$oldUpgradeCluster=$env:DCS_TEST_UPGRADE_CLUSTER;$oldAdminSql=$env:DCS_TEST_SQL_ADMIN
function Query($Client,[string]$Sql,[switch]$Scalar){$command=$Client.CreateCommand();$command.CommandText=$Sql;$command.CommandTimeout=60;try{if($Scalar){return $command.ExecuteScalar()}else{[void]$command.ExecuteNonQuery()}}finally{$command.Dispose()}}
function Check([string]$Name,[scriptblock]$Body){& $Body;$results.Add([PSCustomObject]@{Name=$Name;Passed=$true});Write-Output ('PASS '+$Name)}
function Assert([bool]$Condition,[string]$Message){if(-not $Condition){throw $Message}}
function Refuses([scriptblock]$Body){$refused=$false;try{& $Body | Out-Null}catch{$refused=$true};Assert $refused 'Unsafe operation unexpectedly succeeded.'}
try{
    $connection.Open()
    # Only these fresh, randomly named development objects are ever removed.
    Assert ($database -match '^DcsMigrationTest_[a-f0-9]{32}$' -and $login -match '^DcsMigrationRuntime_[a-f0-9]{32}$') 'Invalid fixture identity.'
    Query $connection "CREATE DATABASE [$database]";$created=$true
    Query $connection "ALTER DATABASE [$database] SET ALLOW_SNAPSHOT_ISOLATION ON"
    $builder=[System.Data.SqlClient.SqlConnectionStringBuilder]::new($admin.ConnectionString);$builder['Initial Catalog']=$database
    $app=[System.Data.SqlClient.SqlConnection]::new($builder.ConnectionString);$app.Open()
    $engine=Join-Path $PSScriptRoot 'sql/Invoke-DcsMigration.ps1';$directory=Join-Path $root 'sql/migrations'
    $manifest=Get-Content -LiteralPath (Join-Path $directory 'manifest.json') -Raw | ConvertFrom-Json
    $migrationCount=@($manifest.migrations).Count
    Check 'Preview does not create ledger, source or control tables' {
        $plan=@(& $engine -ConnectionBuilder $builder -MigrationDirectory $directory)
        Assert ($plan.Count -eq $migrationCount -and @($plan | Where-Object State -ne 'pending').Count -eq 0) 'Unexpected migration plan.'
        Assert ((Query $app "SELECT COUNT(*) FROM sys.tables WHERE name IN('DcsCacheMigrations','WealthClients','Clusters')" -Scalar) -eq 0) 'Preview created tables.'
    }
    $baseline=Join-Path $evidence 'baseline';[void](New-Item -ItemType Directory -Path $baseline)
    Copy-Item -LiteralPath (Join-Path $directory '001-baseline.sql') -Destination $baseline
    [IO.File]::WriteAllText((Join-Path $baseline 'manifest.json'),'{"format_version":1,"migrations":[{"version":1,"file":"001-baseline.sql"}]}',[Text.UTF8Encoding]::new($false))
    Check 'Baseline upgrade preserves historical captured revisions' {
        & $engine -ConnectionBuilder $builder -MigrationDirectory $baseline -Apply | Out-Null
        Query $app "INSERT dcs.Clusters(ClusterId) VALUES('migration-history'); INSERT dcs.Reservations(ClusterId,GenerationId,Epoch,Incarnation,Revision1,Revision2,Revision3) VALUES('migration-history',1,1,NEWID(),7,11,19)"
        & $engine -ConnectionBuilder $builder -MigrationDirectory $directory -Apply | Out-Null
        Assert ((Query $app "SELECT COUNT(*) FROM dcs.ReservationRevisions WHERE ClusterId='migration-history' AND GenerationId=1 AND ((DatasetId=1 AND TargetRevision=7) OR (DatasetId=2 AND TargetRevision=11) OR (DatasetId=3 AND TargetRevision=19))" -Scalar) -eq 3) 'Historical revisions changed during upgrade.'
    }
    Check 'Production migrations contain no demo source data; replay is idempotent' {
        $applied=@(& $engine -ConnectionBuilder $builder -MigrationDirectory $directory -Apply)
        Assert (@($applied | Where-Object State -ne 'applied').Count -eq 0) 'Replay changed applied migrations.'
        Assert ((Query $app 'SELECT COUNT(*) FROM dcs.WealthClients' -Scalar) -eq 0) 'Production migration seeded source data.'
        $again=@(& $engine -ConnectionBuilder $builder -MigrationDirectory $directory -Apply)
        Assert ($again[0].State -eq 'applied') 'Replay changed schema history.'
        Assert ((Query $app 'SELECT COUNT(*) FROM dbo.DcsCacheMigrations' -Scalar) -eq $migrationCount) 'Duplicate migration ledger entry.'
    }
    $copy=Join-Path $evidence 'candidate';[void](New-Item -ItemType Directory -Path $copy)
    foreach($migration in $manifest.migrations){Copy-Item -LiteralPath (Join-Path $directory $migration.file) -Destination $copy}
    Copy-Item -LiteralPath (Join-Path $directory 'manifest.json') -Destination $copy
    Check 'Changed applied migration is refused without changing history' {
        [IO.File]::AppendAllText((Join-Path $copy '001-baseline.sql'),[Environment]::NewLine+'-- checksum tamper test')
        Refuses {& $engine -ConnectionBuilder $builder -MigrationDirectory $copy -Apply}
        Assert ((Query $app 'SELECT COUNT(*) FROM dbo.DcsCacheMigrations' -Scalar) -eq $migrationCount) 'Checksum refusal changed history.'
        Copy-Item -LiteralPath (Join-Path $directory '001-baseline.sql') -Destination (Join-Path $copy '001-baseline.sql') -Force
    }
    Check 'Failure in a later migration rolls back its DDL and ledger' {
        $faultName=('{0:d3}-fault.sql' -f ($migrationCount+1))
        [IO.File]::WriteAllText((Join-Path $copy $faultName),"CREATE TABLE dbo.DcsMigrationFault(Value int);`r`nGO`r`nTHROW 51099,'injected fixture failure',1;",[Text.UTF8Encoding]::new($false))
        $candidate=[PSCustomObject]@{format_version=1;migrations=@($manifest.migrations)+@([PSCustomObject]@{version=($migrationCount+1);file=$faultName})}
        [IO.File]::WriteAllText((Join-Path $copy 'manifest.json'),($candidate | ConvertTo-Json -Depth 5),[Text.UTF8Encoding]::new($false))
        Refuses {& $engine -ConnectionBuilder $builder -MigrationDirectory $copy -Apply}
        Assert ((Query $app "SELECT CASE WHEN OBJECT_ID('dbo.DcsMigrationFault','U') IS NULL THEN 0 ELSE 1 END" -Scalar) -eq 0) 'Failed migration left its table.'
        Assert ((Query $app 'SELECT COUNT(*) FROM dbo.DcsCacheMigrations' -Scalar) -eq $migrationCount) 'Failed migration left a ledger entry.'
    }
    Check 'Future schema version refuses both preview and apply' {
        Query $app "INSERT dbo.DcsCacheMigrations(Version,FileName,Sha256) VALUES(99,'future-fixture.sql',REPLICATE('0',64))"
        try{
            Refuses {& $engine -ConnectionBuilder $builder -MigrationDirectory $directory}
            Refuses {& $engine -ConnectionBuilder $builder -MigrationDirectory $directory -Apply}
        }finally{Query $app 'DELETE FROM dbo.DcsCacheMigrations WHERE Version=99'}
    }
    $registration=Join-Path $evidence 'registration.sql'
    $register=Join-Path $PSScriptRoot 'sql/Invoke-DcsContractRegistration.ps1'
    Push-Location $root
    try{
        cargo run --bin contract-gen -- --sql-registration contracts/datasets.json $registration
        if($LASTEXITCODE -ne 0){throw 'Contract registration generation failed.'}
    }finally{Pop-Location}
    Check 'Contract registration is transactional and replay preserves authority' {
        Refuses {Query $app "EXEC dcs.Lease N'unregistered',N'fixture',N'http://127.0.0.1:19999','11111111-1111-4111-8111-111111111111',10"}
        & $register -ConnectionBuilder $builder -RegistrationFile $registration -Apply | Out-Null
        Assert ((Query $app 'SELECT COUNT(*) FROM dcs.DatasetRegistry' -Scalar) -eq 3) 'Default registry membership mismatch.'
        & $register -ConnectionBuilder $builder -RegistrationFile $registration -Apply | Out-Null
        Assert ((Query $app "SELECT Epoch FROM dcs.Clusters WHERE ClusterId='migration-history'" -Scalar) -eq 0) 'Unchanged registration fenced authority.'
    }
    $contractHash=(Get-FileHash -LiteralPath (Join-Path $root 'contracts/datasets.json') -Algorithm SHA256).Hash.ToLowerInvariant()
    $bytes=New-Object byte[] 32;$random=[Security.Cryptography.RandomNumberGenerator]::Create();try{$random.GetBytes($bytes)}finally{$random.Dispose()}
    $password='Dcs!'+[Convert]::ToBase64String($bytes)
    Query $connection "CREATE LOGIN [$login] WITH PASSWORD=N'$password',CHECK_POLICY=ON";$createdLogin=$true
    Query $app "CREATE USER [$login] FOR LOGIN [$login]; ALTER ROLE dcs_cache_service ADD MEMBER [$login];"
    $limited=[System.Data.SqlClient.SqlConnectionStringBuilder]::new($builder.ConnectionString);$limited['User ID']=$login;$limited['Password']=$password
    $runtime=[System.Data.SqlClient.SqlConnection]::new($limited.ConnectionString);$runtime.Open()
    Check 'Dedicated runtime login cannot DDL, direct DML or edit migration history' {
        foreach($statement in @('CREATE TABLE dbo.Forbidden(Value int)','DELETE FROM dcs.WealthClients','UPDATE dcs.Clusters SET Epoch=0','DELETE FROM dcs.ReservationRevisions','DELETE FROM dcs.DatasetRegistry','DELETE FROM dcs.ContractState','DELETE FROM dbo.DcsCacheMigrations',"EXEC dcs.ApplySourceMutation 1,'create',N'{}'")){Refuses {Query $runtime $statement}}
        Assert ((Query $runtime "SELECT IS_SRVROLEMEMBER('sysadmin')" -Scalar) -eq 0) 'Runtime is sysadmin.'
        Assert ((Query $runtime "SELECT IS_MEMBER('db_owner')" -Scalar) -eq 0) 'Runtime is db_owner.'
        Assert ((Query $runtime 'SELECT COUNT(*) FROM dcs.WealthClients' -Scalar) -eq 0) 'Runtime extraction failed.'
        Query $app 'CREATE PROCEDURE dcs.ForbiddenFixture AS SELECT 1'
        Refuses {Query $runtime 'EXEC dcs.ForbiddenFixture'}
    }
    Check 'Production entry point rejects development certificate trust' {
        $protected=ConvertTo-SecureString $builder.ConnectionString -AsPlainText -Force
        Refuses {& (Join-Path $PSScriptRoot 'apply-sql-migrations.ps1') -ConnectionString $protected -WhatIf}
    }
    Check 'Noncontiguous captured revision survives newer intent and fences publication' {
        # Authority-only boundary fixture. Physical fourth-cache extraction is a separate gate.
        Query $app "EXEC dcs.Lease N'normalized-fixture',N'fixture',N'http://127.0.0.1:19999','11111111-1111-4111-8111-111111111111',300,'$contractHash'; INSERT dcs.RefreshIntents(ClusterId,DatasetId,RequestedRevision) VALUES('normalized-fixture',17,19)"
        Query $app "INSERT dcs.DatasetRegistry(DatasetId,Name,SchemaVersion,DefinitionHash,Decoders) VALUES(17,'authority_boundary_only',1,REPLICATE('0',64),N'[{`"schema_version`":1}]')"
        Query $runtime "EXEC dcs.Reserve N'normalized-fixture',N'fixture','11111111-1111-4111-8111-111111111111',1"
        Query $app "UPDATE dcs.RefreshIntents SET RequestedRevision=23 WHERE ClusterId='normalized-fixture' AND DatasetId=17"
        Query $runtime "EXEC dcs.StartRefreshAttempt N'normalized-fixture',N'fixture','11111111-1111-4111-8111-111111111111',1,1,17"
        Assert ((Query $runtime "SELECT TargetRevision FROM dcs.RefreshAttempts WHERE ClusterId='normalized-fixture' AND DatasetId=17 AND GenerationId=1" -Scalar) -eq 19) 'Attempt captured a newer revision.'
        $identity=Query $app "SELECT CONVERT(nvarchar(36),IdentityId) FROM dcs.Clusters WHERE ClusterId='normalized-fixture'" -Scalar
        $nodes=@(1,2,3,17) | ForEach-Object {[PSCustomObject]@{dataset_id=$_;generation=1;epoch=1;schema_version=1;byte_length=128;sha256=('0'*64)}}
        $valid=[PSCustomObject]@{cluster_id=$identity;snapshots=@($nodes)} | ConvertTo-Json -Depth 5 -Compress
        $missing=[PSCustomObject]@{cluster_id=$identity;snapshots=@($nodes | Where-Object dataset_id -ne 17)} | ConvertTo-Json -Depth 5 -Compress
        Refuses {Query $runtime ("EXEC dcs.Publish N'normalized-fixture',N'fixture','11111111-1111-4111-8111-111111111111',1,1,N'"+$missing+"'")}
        Query $runtime ("EXEC dcs.Publish N'normalized-fixture',N'fixture','11111111-1111-4111-8111-111111111111',1,1,N'"+$valid+"'")
        Assert ((Query $runtime "SELECT SatisfiedRevision FROM dcs.RefreshIntents WHERE ClusterId='normalized-fixture' AND DatasetId=17" -Scalar) -eq 19) 'Publication satisfied an uncaptured intent.'
        Assert ((Query $runtime "SELECT RequestedRevision FROM dcs.RefreshIntents WHERE ClusterId='normalized-fixture' AND DatasetId=17" -Scalar) -eq 23) 'Publication forgot a newer intent.'
        Assert ((Query $runtime "SELECT State FROM dcs.RefreshAttempts WHERE ClusterId='normalized-fixture' AND DatasetId=17" -Scalar) -eq 'committed') 'Attempt was not committed.'
        Refuses {Query $runtime "EXEC dcs.StartRefreshAttempt N'normalized-fixture',N'fixture','11111111-1111-4111-8111-111111111111',1,1,29"}
    }
    Check 'Independent SQL publications merge current siblings and satisfy only captured replacement revisions' {
        $identity=Query $app "SELECT CONVERT(nvarchar(36),IdentityId) FROM dcs.Clusters WHERE ClusterId='normalized-fixture'" -Scalar
        Query $app "UPDATE dcs.RefreshIntents SET RequestedRevision=CASE DatasetId WHEN 1 THEN 10 WHEN 2 THEN 20 ELSE RequestedRevision END WHERE ClusterId='normalized-fixture'"
        Query $runtime "EXEC dcs.Reserve N'normalized-fixture',N'fixture','11111111-1111-4111-8111-111111111111',1"
        Query $runtime "EXEC dcs.Reserve N'normalized-fixture',N'fixture','11111111-1111-4111-8111-111111111111',1"
        Query $app "UPDATE dcs.RefreshIntents SET RequestedRevision=12 WHERE ClusterId='normalized-fixture' AND DatasetId=1"
        $first=[PSCustomObject]@{cluster_id=$identity;snapshots=@([PSCustomObject]@{dataset_id=1;generation=2;epoch=1;schema_version=1;byte_length=128;sha256=('1'*64)})}|ConvertTo-Json -Depth 5 -Compress
        $merged=Query $runtime ("EXEC dcs.Publish N'normalized-fixture',N'fixture','11111111-1111-4111-8111-111111111111',1,2,N'"+$first+"',@Partial=1") -Scalar
        $head=$merged|ConvertFrom-Json
        Assert (@($head.snapshots).Count -eq 4) 'Partial publication discarded a sibling.'
        Assert ((Query $runtime "SELECT SatisfiedRevision FROM dcs.RefreshIntents WHERE ClusterId='normalized-fixture' AND DatasetId=1" -Scalar) -eq 10) 'Publication satisfied a later uncaptured revision.'
        $second=[PSCustomObject]@{cluster_id=$identity;snapshots=@([PSCustomObject]@{dataset_id=2;generation=3;epoch=1;schema_version=1;byte_length=128;sha256=('2'*64)})}|ConvertTo-Json -Depth 5 -Compress
        $merged=Query $runtime ("EXEC dcs.Publish N'normalized-fixture',N'fixture','11111111-1111-4111-8111-111111111111',1,3,N'"+$second+"',@Partial=1") -Scalar
        $head=$merged|ConvertFrom-Json
        Assert (@($head.snapshots).Count -eq 4 -and @($head.snapshots|Where-Object dataset_id -eq 1)[0].generation -eq 2) 'A later sibling publication replaced the latest head with stale state.'
        Assert ((Query $runtime "SELECT SatisfiedRevision FROM dcs.RefreshIntents WHERE ClusterId='normalized-fixture' AND DatasetId=1" -Scalar) -eq 10) 'Unselected dataset revision was satisfied.'
        Assert ((Query $runtime "SELECT SatisfiedRevision FROM dcs.RefreshIntents WHERE ClusterId='normalized-fixture' AND DatasetId=2" -Scalar) -eq 20) 'Selected captured revision was not satisfied.'
        Assert ((Query $runtime "SELECT SatisfiedRevision FROM dcs.RefreshIntents WHERE ClusterId='normalized-fixture' AND DatasetId=17" -Scalar) -eq 19) 'Untouched noncontiguous dataset changed.'
        Query $app 'DELETE dcs.DatasetRegistry WHERE DatasetId=17'
    }
    Check 'Retention is opt-in, bounded, fenced and preserves heads, recent retries and sequence high water' {
        $incarnation='33333333-3333-4333-8333-333333333333'
        Query $runtime "EXEC dcs.Lease N'retention-fixture',N'fixture',N'http://127.0.0.1:19997','$incarnation',300,'$contractHash'"
        $identity=Query $app "SELECT CONVERT(varchar(36),IdentityId) FROM dcs.Clusters WHERE ClusterId='retention-fixture'" -Scalar
        foreach($generation in 1..4){
            $manifestJson='{"version":3,"cluster_id":"'+$identity+'","snapshots":[{"dataset_id":1,"generation":'+$generation+'}]}'
            Query $app "INSERT dcs.Generations(ClusterId,GenerationId,Epoch,Manifest,NodeId,CommittedUtc) VALUES('retention-fixture',$generation,1,N'$manifestJson','fixture',DATEADD(day,-2,SYSUTCDATETIME())); INSERT dcs.Reservations(ClusterId,GenerationId,Epoch,Incarnation,Revision1,Revision2,Revision3,CreatedUtc) VALUES('retention-fixture',$generation,1,'$incarnation',0,0,0,DATEADD(day,-2,SYSUTCDATETIME()))"
        }
        Query $app "UPDATE dcs.Clusters SET HeadGeneration=4,NextGeneration=9,CommittedManifest=N'$manifestJson' WHERE ClusterId='retention-fixture'; INSERT dcs.Operations(ClusterId,Caller,IdempotencyKey,Fingerprint,DatasetId,Action,TargetRevision,Epoch,CreatedUtc,ActivationGeneration) VALUES('retention-fixture','fixture','expired',REPLICATE('a',64),1,'reload',1,1,DATEADD(day,-2,SYSUTCDATETIME()),1),('retention-fixture','fixture','recent',REPLICATE('b',64),1,'reload',2,1,SYSUTCDATETIME(),2),('retention-fixture','fixture','pending',REPLICATE('c',64),1,'reload',3,1,DATEADD(day,-2,SYSUTCDATETIME()),NULL)"
        $prefix="EXEC dcs.RetainHistory N'retention-fixture',N'fixture','$incarnation',1"
        Query $runtime $prefix
        Assert ((Query $app "SELECT COUNT(*) FROM dcs.Operations WHERE ClusterId='retention-fixture'" -Scalar) -eq 3) 'Default retention removed idempotency history.'
        Refuses {Query $runtime ($prefix+',3600,NULL')}
        Refuses {Query $runtime ($prefix+',3600,7200')}
        Refuses {Query $runtime "EXEC dcs.RetainHistory N'retention-fixture',N'fixture','$incarnation',0,3600,3600"}
        Query $runtime ($prefix+',3600,3600,2,1')
        Assert ((Query $app "SELECT COUNT(*) FROM dcs.Operations WHERE ClusterId='retention-fixture' AND IdempotencyKey IN('recent','pending')" -Scalar) -eq 2) 'Recent retry or pending operation was removed.'
        Assert ((Query $app "SELECT COUNT(*) FROM dcs.Operations WHERE ClusterId='retention-fixture' AND IdempotencyKey='expired'" -Scalar) -eq 0) 'Expired terminal operation was retained unexpectedly.'
        Assert ((Query $app "SELECT COUNT(*) FROM dcs.Generations WHERE ClusterId='retention-fixture' AND GenerationId IN(2,3,4)" -Scalar) -eq 3) 'Head, previous generation or recent operation reference was pruned.'
        Assert ((Query $app "SELECT COUNT(*) FROM dcs.Generations WHERE ClusterId='retention-fixture' AND GenerationId=1" -Scalar) -eq 0) 'Aged unreferenced catalogue entry was not pruned.'
        Query $app "INSERT dcs.Reservations(ClusterId,GenerationId,Epoch,Incarnation,Revision1,Revision2,Revision3) VALUES('retention-fixture',9,1,'$incarnation',0,0,0)"
        Query $runtime ($prefix+",NULL,NULL,2,1000,N'[9]'")
        Assert ((Query $app "SELECT COUNT(*) FROM dcs.Reservations WHERE ClusterId='retention-fixture' AND GenerationId=9" -Scalar) -eq 0) 'Abandoned publication was not fenced.'
        Refuses {Query $runtime "EXEC dcs.Publish N'retention-fixture',N'fixture','$incarnation',1,9,N'{}',1"}
        Assert ((Query $app "SELECT NextGeneration FROM dcs.Clusters WHERE ClusterId='retention-fixture'" -Scalar) -eq 9) 'Retention rewound generation high water.'
    }
    if(-not $SkipRustIntegration){
        Check 'Actual Rust lease, source, mutation, publication and failure paths use only runtime role' {
            $env:DCS_TEST_SQL=$limited.ConnectionString;$env:DCS_TEST_SQL_ADMIN=$builder.ConnectionString
            Push-Location $root
            try{
                cargo test --test sql_authority -- --ignored
                if($LASTEXITCODE -ne 0){throw 'Restricted runtime integration failed.'}
                cargo test --lib sql::tests:: -- --ignored --test-threads=1
                if($LASTEXITCODE -ne 0){throw 'Restricted runtime decoding failed.'}
                cargo test --lib runtime::concurrency_tests:: -- --ignored --test-threads=1
                if($LASTEXITCODE -ne 0){throw 'Concurrent SQL publication failed.'}
            }finally{Pop-Location}
        }
    }
    Check 'Append-only registration fences old writers; generated extra mutations retain least privilege' {
        Query $runtime "EXEC dcs.Lease N'registry-append',N'fixture',N'http://127.0.0.1:19999','22222222-2222-4222-8222-222222222222',300,'$contractHash'"
        Query $runtime "EXEC dcs.Reserve N'registry-append',N'fixture','22222222-2222-4222-8222-222222222222',1"
        $expanded=Get-Content -LiteralPath (Join-Path $root 'contracts/datasets.json') -Raw | ConvertFrom-Json
        $expanded.datasets+=@{id=17;name='blocked_accounts';schema_version=1;kind='int64_set';key='WealthClientsKey';value=$null}
        $expanded.operations+=@{name='BlockedAccountsExists';wire_name='blocked_accounts_exists';dataset_id=17;fields=@(@{name='account_number';type='i64'})}
        $expanded.records+=@{name='AccountFlagsValue';fields=@(@{name='enabled';type='bool'},@{name='score';type='f64'},@{name='counter';type='u32'},@{name='session_guid';type='uuid'})}
        $expanded.datasets+=@{id=29;name='account_flags';schema_version=1;kind='fixed_map';key='WealthClientsKey';value='AccountFlagsValue'}
        foreach($action in @('Exists','Fetch')){$expanded.operations+=@{name=('AccountFlags'+$action);wire_name=('account_flags_'+$action.ToLowerInvariant());dataset_id=29;fields=@(@{name='account_number';type='i64'})}}
        $nullableFields=@();foreach($pair in @(@('signed32','i32'),@('signed64','i64'),@('unsigned32','u32'),@('score','f64'),@('enabled','bool'),@('session_guid','uuid'))){$nullableFields+=@{name=$pair[0];type=$pair[1];nullable=$true}}
        $nullableFields+=@{name='required_marker';type='i32'}
        $expanded.records+=@{name='NullableValue';fields=$nullableFields}
        $expanded.datasets+=@{id=47;name='nullable_profiles';schema_version=1;kind='fixed_map';key='WealthClientsKey';value='NullableValue'}
        $expanded.records+=@{name='GuidSubjectKey';fields=@(@{name='client_id';type='uuid'})}
        $expanded.datasets+=@{id=41;name='guid_subjects';schema_version=1;kind='guid_set';key='GuidSubjectKey';value=$null}
        $expanded.operations+=@{name='GuidSubjectsExists';wire_name='guid_subjects_exists';dataset_id=41;fields=@(@{name='client_id';type='uuid'})}
        $expanded.records+=@{name='StringSubjectKey';fields=@(@{name='label';type='string';encoding='utf8_trim_white_space_v1'})}
        $expanded.datasets+=@{id=59;name='string_subjects';schema_version=1;kind='string_set';key='StringSubjectKey';value=$null}
        $expanded.operations+=@{name='StringSubjectsExists';wire_name='string_subjects_exists';dataset_id=59;fields=@(@{name='label';type='string'})}
        foreach($action in @('Exists','Fetch')){$expanded.operations+=@{name=('NullableProfiles'+$action);wire_name=('nullable_profiles_'+$action.ToLowerInvariant());dataset_id=47;fields=@(@{name='account_number';type='i64'})}}
        $expandedContract=Join-Path $evidence 'expanded-contract.json';$expandedRegistration=Join-Path $evidence 'expanded-registration.sql'
        [IO.File]::WriteAllText($expandedContract,($expanded | ConvertTo-Json -Depth 32),[Text.UTF8Encoding]::new($false))
        Push-Location $root
        try{
            cargo run --bin contract-gen -- --sql-registration $expandedContract $expandedRegistration
            if($LASTEXITCODE -ne 0){throw 'Expanded SQL generation failed.'}
        }finally{Pop-Location}
        Query $app 'CREATE TABLE dcs.BlockedAccounts(AccountNumber bigint NOT NULL PRIMARY KEY); CREATE TABLE dcs.AccountFlags(AccountNumber bigint NOT NULL PRIMARY KEY,Enabled bit NOT NULL,Score float NOT NULL,Counter bigint NOT NULL,SessionGuid uniqueidentifier NOT NULL); GRANT SELECT ON OBJECT::dcs.BlockedAccounts TO dcs_cache_service; GRANT SELECT ON OBJECT::dcs.AccountFlags TO dcs_cache_service;'
        Query $app 'CREATE TABLE dcs.NullableProfiles(AccountNumber bigint NOT NULL PRIMARY KEY,Signed32 int NULL,Signed64 bigint NULL,Unsigned32 bigint NULL,Score float NULL,Enabled bit NULL,SessionGuid uniqueidentifier NULL,RequiredMarker int NOT NULL); GRANT SELECT ON OBJECT::dcs.NullableProfiles TO dcs_cache_service;'
        Query $app 'CREATE TABLE dcs.GuidSubjects(ClientId uniqueidentifier NOT NULL PRIMARY KEY); GRANT SELECT ON OBJECT::dcs.GuidSubjects TO dcs_cache_service;'
        Query $app 'CREATE TABLE dcs.StringSubjects(Label varbinary(512) NOT NULL PRIMARY KEY); GRANT SELECT ON OBJECT::dcs.StringSubjects TO dcs_cache_service;'
        $faultRegistration=Join-Path $evidence 'fault-registration.sql'
        [IO.File]::WriteAllText($faultRegistration,([IO.File]::ReadAllText($expandedRegistration)+[Environment]::NewLine+"THROW 51099,'injected registration failure',1;"),[Text.UTF8Encoding]::new($false))
        Refuses {& $register -ConnectionBuilder $builder -RegistrationFile $faultRegistration -Apply}
        Assert ((Query $app 'SELECT COUNT(*) FROM dcs.DatasetRegistry' -Scalar) -eq 3) 'Registration rollback left new datasets.'
        Assert ((Query $app "SELECT Epoch FROM dcs.Clusters WHERE ClusterId='registry-append'" -Scalar) -eq 1) 'Registration rollback left a fenced writer.'
        & $register -ConnectionBuilder $builder -RegistrationFile $expandedRegistration -Apply | Out-Null
        Assert ((Query $app 'SELECT COUNT(*) FROM dcs.DatasetRegistry' -Scalar) -eq 8) 'Expanded registry membership mismatch.'
        Refuses {& $register -ConnectionBuilder $builder -RegistrationFile $registration -Apply}
        Refuses {& $register -ConnectionBuilder $limited -RegistrationFile $expandedRegistration -Apply}
        Refuses {Query $runtime "EXEC dcs.Lease N'registry-append',N'fixture',N'http://127.0.0.1:19999','22222222-2222-4222-8222-222222222222',300,'$contractHash'"}
        Refuses {Query $runtime "EXEC dcs.Reserve N'registry-append',N'fixture','22222222-2222-4222-8222-222222222222',1"}
        Refuses {Query $runtime "DELETE FROM dcs.AccountFlags"}
        $expandedHash=(Get-FileHash -LiteralPath $expandedContract -Algorithm SHA256).Hash.ToLowerInvariant()
        Query $runtime "EXEC dcs.Lease N'registry-append',N'fixture',N'http://127.0.0.1:19999','22222222-2222-4222-8222-222222222222',300,'$expandedHash'"
        Query $runtime ("EXEC dcs.ApplyOperation N'registry-append',N'fixture','22222222-2222-4222-8222-222222222222',3,N'fixture',N'extra-create','"+('1'*64)+"',17,'create',N'{`"account_number`":77}'")
        Assert ((Query $runtime 'SELECT COUNT(*) FROM dcs.BlockedAccounts WHERE AccountNumber=77' -Scalar) -eq 1) 'Static nested mutation ownership chain failed.'
        $mutationPrefix="EXEC dcs.ApplyOperation N'registry-append',N'fixture','22222222-2222-4222-8222-222222222222',3,N'fixture',N'extra-map','"+('2'*64)+"',29,'create',N'"
        foreach($payload in @('{"account_number":88,"value":{"enabled":"true","score":1.5,"counter":1,"session_guid":"00112233-4455-6677-8899-aabbccddeeff"}}','{"account_number":88,"value":{"enabled":true,"score":1.5,"counter":-1,"session_guid":"00112233-4455-6677-8899-aabbccddeeff"}}','{"account_number":88,"value":{"enabled":true,"score":1.5,"counter":1,"session_guid":"00112233-4455-6677-8899-aabbccddeeff-suffix"}}')){
            Refuses {Query $runtime ($mutationPrefix+$payload+"'")}
        }
        Query $runtime ($mutationPrefix+'{"account_number":88,"value":{"enabled":true,"score":1.5,"counter":4294967295,"session_guid":"00112233-4455-6677-8899-aabbccddeeff"}}'+"'")
        Assert ((Query $runtime 'SELECT Counter FROM dcs.AccountFlags WHERE AccountNumber=88' -Scalar) -eq 4294967295) 'Typed mutation failed after refused inputs.'
    }
    if(-not $SkipRustIntegration){
        Check 'Actual expanded Rust SQL extraction, mmap, REST, upgrade and independent refresh' {
            $env:DCS_TEST_UPGRADE_CLUSTER=Query $app "SELECT TOP(1) ClusterId FROM dcs.Clusters WHERE CommittedManifest IS NOT NULL AND ClusterId LIKE 'integration-%' ORDER BY UpdatedUtc DESC" -Scalar
            Assert (-not [string]::IsNullOrWhiteSpace($env:DCS_TEST_UPGRADE_CLUSTER)) 'Original committed head fixture is missing.'
            $fixture=Join-Path $evidence 'service-source';[void](New-Item -ItemType Directory -Path $fixture)
            foreach($name in @('src','codegen')){Copy-Item -LiteralPath (Join-Path $root $name) -Destination $fixture -Recurse}
            foreach($name in @('build.rs','Cargo.lock')){Copy-Item -LiteralPath (Join-Path $root $name) -Destination $fixture}
            [void](New-Item -ItemType Directory -Path (Join-Path $fixture 'contracts'))
            Copy-Item -LiteralPath (Join-Path $evidence 'expanded-contract.json') -Destination (Join-Path $fixture 'contracts/datasets.json')
            [void](New-Item -ItemType Directory -Path (Join-Path $fixture 'web'))
            Copy-Item -LiteralPath (Join-Path $root 'web/dist') -Destination (Join-Path $fixture 'web') -Recurse
            [void](New-Item -ItemType Directory -Path (Join-Path $fixture 'tests'))
            Copy-Item -LiteralPath (Join-Path $root 'tests/sql_registry.rs') -Destination (Join-Path $fixture 'tests')
            $cargo=[IO.File]::ReadAllText((Join-Path $root 'Cargo.toml')).Replace('name = "dcs-cache-service"','name = "dcs-cache-sql-registry-fixture"').Replace('default-run = "dcs-cache-service"','default-run = "dcs-cache-sql-registry-fixture"')
            $cargo+=[Environment]::NewLine+'[lib]'+[Environment]::NewLine+'name = "dcs_cache_service"'+[Environment]::NewLine+'path = "src/lib.rs"'+[Environment]::NewLine
            [IO.File]::WriteAllText((Join-Path $fixture 'Cargo.toml'),$cargo,[Text.UTF8Encoding]::new($false))
            $env:DCS_TEST_SQL=$limited.ConnectionString;$env:DCS_TEST_SQL_ADMIN=$builder.ConnectionString
            cargo test --offline --manifest-path (Join-Path $fixture 'Cargo.toml') --target-dir (Join-Path $root 'target') --test sql_registry -- --ignored
            if($LASTEXITCODE -ne 0){throw 'Expanded SQL registry integration failed.'}
        }
        Check 'Proven compatible schema upgrade fences old writers and publishes schema2 from actual SQL' {
            $fixture=Join-Path $evidence 'service-source'
            $expandedRegistration=Join-Path $evidence 'expanded-registration.sql'
            $expandedHash=(Get-FileHash -LiteralPath (Join-Path $evidence 'expanded-contract.json') -Algorithm SHA256).Hash.ToLowerInvariant()
            $compatible=Get-Content -LiteralPath (Join-Path $evidence 'expanded-contract.json') -Raw|ConvertFrom-Json
            $oldMetadata=Join-Path $evidence 'expanded-schema1.json'
            cargo run --offline --bin contract-gen -- --metadata (Join-Path $evidence 'expanded-contract.json') $oldMetadata
            if($LASTEXITCODE -ne 0){throw 'Historical schema metadata generation failed.'}
            $oldMetadata=Get-Content -LiteralPath $oldMetadata -Raw|ConvertFrom-Json
            foreach($dataset in $compatible.datasets){$dataset.schema_version=2;$dataset|Add-Member compatible_schemas @(@{schema_version=1;layout_fingerprint=($oldMetadata.datasets|Where-Object dataset_id -eq $dataset.id).layout_fingerprint})}
            $compatibleContract=Join-Path $evidence 'compatible-contract.json';$compatibleRegistration=Join-Path $evidence 'compatible-registration.sql'
            [IO.File]::WriteAllText($compatibleContract,($compatible|ConvertTo-Json -Depth 32),[Text.UTF8Encoding]::new($false))
            cargo run --offline --bin contract-gen -- --sql-registration $compatibleContract $compatibleRegistration
            if($LASTEXITCODE -ne 0){throw 'Compatible SQL registration generation failed.'}
            & $register -ConnectionBuilder $builder -RegistrationFile $compatibleRegistration -Apply|Out-Null
            Assert ((Query $app 'SELECT COUNT(*) FROM dcs.DatasetRegistry WHERE SchemaVersion=2' -Scalar) -eq 8) 'Compatible schema upgrade was not registered.'
            Refuses {& $register -ConnectionBuilder $builder -RegistrationFile $expandedRegistration -Apply}
            $compatibleHash=(Get-FileHash -LiteralPath $compatibleContract -Algorithm SHA256).Hash.ToLowerInvariant()
            Refuses {Query $runtime "EXEC dcs.Lease N'registry-append',N'fixture',N'http://127.0.0.1:19999','22222222-2222-4222-8222-222222222222',300,'$expandedHash'"}
            Query $runtime "EXEC dcs.Lease N'schema-rule-fixture',N'fixture',N'http://127.0.0.1:19999','44444444-4444-4444-8444-444444444444',300,'$compatibleHash'; EXEC dcs.Reserve N'schema-rule-fixture',N'fixture','44444444-4444-4444-8444-444444444444',1"
            $schemaIdentity=Query $app "SELECT CONVERT(varchar(36),IdentityId) FROM dcs.Clusters WHERE ClusterId='schema-rule-fixture'" -Scalar
            $unknown='{"cluster_id":"'+$schemaIdentity+'","snapshots":[{"dataset_id":1,"generation":1,"epoch":1,"schema_version":99,"byte_length":128,"sha256":"'+('0'*64)+'"}]}'
            Refuses {Query $runtime ("EXEC dcs.Publish N'schema-rule-fixture',N'fixture','44444444-4444-4444-8444-444444444444',1,1,N'"+$unknown+"',1")}
            Copy-Item -LiteralPath $compatibleContract -Destination (Join-Path $fixture 'contracts/datasets.json')
            Copy-Item -LiteralPath (Join-Path $root 'tests/sql_compatibility.rs') -Destination (Join-Path $fixture 'tests')
            cargo test --offline --manifest-path (Join-Path $fixture 'Cargo.toml') --target-dir (Join-Path $root 'target') --test sql_compatibility -- --ignored
            if($LASTEXITCODE -ne 0){throw 'Compatible SQL runtime upgrade failed.'}
        }
    }
}catch{$failure=$_.Exception.GetType().FullName;Write-Output ('FAIL '+$failure);Write-Output $_.ScriptStackTrace}finally{
    $env:DCS_TEST_SQL=$oldSql;$env:DCS_TEST_UPGRADE_CLUSTER=$oldUpgradeCluster;$env:DCS_TEST_SQL_ADMIN=$oldAdminSql
    if($runtime){$runtime.Dispose()};if($app){$app.Dispose()}
    [System.Data.SqlClient.SqlConnection]::ClearAllPools()
    if($connection.State -eq 'Open'){
        if($created){try{Query $connection "ALTER DATABASE [$database] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [$database]";$databaseRemoved=$true}catch{$failure='FixtureDatabaseCleanupFailed'}}
        if($createdLogin){try{Query $connection "DROP LOGIN [$login]";$loginRemoved=$true}catch{$failure='FixtureLoginCleanupFailed'}}
    }
    $connection.Dispose();$admin.Clear();if($builder){$builder.Clear()};if($limited){$limited.Clear()}
    [PSCustomObject]@{Passed=($null -eq $failure);Checks=@($results.ToArray());Failure=$failure;DatabaseRemoved=$databaseRemoved;LoginRemoved=$loginRemoved;Utc=[DateTime]::UtcNow.ToString('o')} | ConvertTo-Json -Depth 6 | Set-Content -LiteralPath (Join-Path $evidence 'result.json') -Encoding UTF8
    Write-Output ('Evidence: '+$evidence)
}
if($failure){throw 'SQL migration/permission checks failed; inspect the redacted evidence.'}
