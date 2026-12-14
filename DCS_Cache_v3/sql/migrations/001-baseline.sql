-- Baseline migration1. Apply only with scripts/apply-sql-migrations.ps1.
-- Database creation, snapshot-isolation setup, identities and source population are separate deployment steps.
IF SCHEMA_ID('dcs') IS NULL EXEC('CREATE SCHEMA dcs');
GO
IF OBJECT_ID('dcs.Clusters') IS NULL
CREATE TABLE dcs.Clusters(
 ClusterId nvarchar(100) NOT NULL PRIMARY KEY, IdentityId uniqueidentifier NOT NULL DEFAULT NEWID(),
 LeaderNode nvarchar(200), LeaderUrl nvarchar(1000), Incarnation uniqueidentifier,
 Epoch bigint NOT NULL DEFAULT 0, LeaseUntilUtc datetime2(3) NOT NULL DEFAULT '19700101',
 NextGeneration bigint NOT NULL DEFAULT 0, HeadGeneration bigint NOT NULL DEFAULT 0,
 CommittedManifest nvarchar(max), UpdatedUtc datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME());
IF OBJECT_ID('dcs.Reservations') IS NULL
CREATE TABLE dcs.Reservations(ClusterId nvarchar(100) NOT NULL,GenerationId bigint NOT NULL,Epoch bigint NOT NULL,Incarnation uniqueidentifier NOT NULL,
 Revision1 bigint NOT NULL,Revision2 bigint NOT NULL,Revision3 bigint NOT NULL,CreatedUtc datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
 PRIMARY KEY(ClusterId,GenerationId));
IF OBJECT_ID('dcs.Generations') IS NULL
CREATE TABLE dcs.Generations(ClusterId nvarchar(100) NOT NULL,GenerationId bigint NOT NULL,Epoch bigint NOT NULL,Manifest nvarchar(max) NOT NULL,
 NodeId nvarchar(200) NOT NULL,CommittedUtc datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),PRIMARY KEY(ClusterId,GenerationId));
IF OBJECT_ID('dcs.RefreshIntents') IS NULL
CREATE TABLE dcs.RefreshIntents(ClusterId nvarchar(100) NOT NULL,DatasetId int NOT NULL,RequestedRevision bigint NOT NULL DEFAULT 0,SatisfiedRevision bigint NOT NULL DEFAULT 0,
 PRIMARY KEY(ClusterId,DatasetId));
IF OBJECT_ID('dcs.RefreshAttempts') IS NULL
CREATE TABLE dcs.RefreshAttempts(ClusterId nvarchar(100) NOT NULL,DatasetId int NOT NULL,GenerationId bigint NOT NULL,Epoch bigint NOT NULL,
 TargetRevision bigint NOT NULL,State varchar(20) NOT NULL,ErrorCode varchar(40) NULL,StartedUtc datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),CompletedUtc datetime2(3) NULL,
 PRIMARY KEY(ClusterId,DatasetId,GenerationId));
IF OBJECT_ID('dcs.Operations') IS NULL
CREATE TABLE dcs.Operations(OperationId uniqueidentifier NOT NULL PRIMARY KEY DEFAULT NEWID(),ClusterId nvarchar(100) NOT NULL,Caller nvarchar(200) NOT NULL,
 IdempotencyKey nvarchar(200) NOT NULL,Fingerprint char(64) NOT NULL,DatasetId int NOT NULL,Action nvarchar(20) NOT NULL,TargetRevision bigint NOT NULL,
 Epoch bigint NOT NULL,CreatedUtc datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),UNIQUE(ClusterId,Caller,IdempotencyKey));
IF OBJECT_ID('dcs.WealthClients') IS NULL CREATE TABLE dcs.WealthClients(AccountNumber bigint NOT NULL PRIMARY KEY);
IF OBJECT_ID('dcs.GeoLocations') IS NULL CREATE TABLE dcs.GeoLocations(Latitude float NOT NULL,Longitude float NOT NULL,Accurate bit NOT NULL,PRIMARY KEY(Latitude,Longitude,Accurate));
IF OBJECT_ID('dcs.PaymentFrequency') IS NULL CREATE TABLE dcs.PaymentFrequency(AccountNumber bigint NOT NULL PRIMARY KEY,Profile int NOT NULL,Nid bigint NOT NULL,ExceptionCode int NOT NULL,PaymentsInWindow int NOT NULL,SessionGuid uniqueidentifier NOT NULL);
GO
IF COL_LENGTH('dcs.Operations','ActivationGeneration') IS NULL ALTER TABLE dcs.Operations ADD ActivationGeneration bigint NULL;
GO
-- Backfill audit visibility when upgrading an existing development database.
UPDATE o SET ActivationGeneration=p.GenerationId FROM dcs.Operations o CROSS APPLY(
 SELECT MIN(g.GenerationId) GenerationId FROM dcs.Generations g JOIN dcs.Reservations r ON r.ClusterId=g.ClusterId AND r.GenerationId=g.GenerationId
 CROSS APPLY OPENJSON(g.Manifest,'$.snapshots') WITH(dataset_id int,generation bigint) n
 WHERE g.ClusterId=o.ClusterId AND n.dataset_id=o.DatasetId AND n.generation=g.GenerationId
 AND CASE o.DatasetId WHEN 1 THEN r.Revision1 WHEN 2 THEN r.Revision2 ELSE r.Revision3 END>=o.TargetRevision
) p WHERE o.ActivationGeneration IS NULL AND p.GenerationId IS NOT NULL;
GO
CREATE OR ALTER PROCEDURE dcs.Lease @ClusterId nvarchar(100),@Node nvarchar(200),@Url nvarchar(1000),@Incarnation uniqueidentifier,@Seconds int AS
BEGIN
 SET NOCOUNT ON;SET XACT_ABORT ON;BEGIN TRAN;
 IF @Seconds<3 OR @Seconds>300 THROW 51000,'Invalid lease duration',1;
 IF NOT EXISTS(SELECT 1 FROM dcs.Clusters WITH(UPDLOCK,HOLDLOCK) WHERE ClusterId=@ClusterId)
 BEGIN
  INSERT dcs.Clusters(ClusterId) VALUES(@ClusterId);
  INSERT dcs.RefreshIntents(ClusterId,DatasetId) VALUES(@ClusterId,1),(@ClusterId,2),(@ClusterId,3);
 END;
 DECLARE @Existing uniqueidentifier,@Until datetime2(3);
 SELECT @Existing=Incarnation,@Until=LeaseUntilUtc FROM dcs.Clusters WITH(UPDLOCK,HOLDLOCK) WHERE ClusterId=@ClusterId;
 DECLARE @Now datetime2(3)=SYSUTCDATETIME();
 IF @Until<=@Now UPDATE dcs.Clusters SET LeaderNode=@Node,LeaderUrl=@Url,Incarnation=@Incarnation,Epoch=Epoch+1,LeaseUntilUtc=DATEADD(second,@Seconds,@Now),UpdatedUtc=@Now WHERE ClusterId=@ClusterId;
 ELSE IF @Existing=@Incarnation UPDATE dcs.Clusters SET LeaseUntilUtc=DATEADD(second,@Seconds,@Now),UpdatedUtc=@Now WHERE ClusterId=@ClusterId;
 SELECT CONVERT(nvarchar(36),IdentityId) IdentityId,Epoch,NextGeneration,CONVERT(bit,CASE WHEN Incarnation=@Incarnation THEN 1 ELSE 0 END) IsLeader,LeaderUrl,
  CommittedManifest,CONVERT(varchar(33),@Now,127) VerifiedUtc FROM dcs.Clusters WHERE ClusterId=@ClusterId;
 COMMIT;
END;
GO
CREATE OR ALTER PROCEDURE dcs.Reserve @ClusterId nvarchar(100),@Node nvarchar(200),@Incarnation uniqueidentifier,@Epoch bigint AS
BEGIN
 SET NOCOUNT ON;SET XACT_ABORT ON;BEGIN TRAN;
 DECLARE @Owner uniqueidentifier,@ActualEpoch bigint,@Until datetime2(3),@Generation bigint,@R1 bigint,@R2 bigint,@R3 bigint;
 SELECT @Owner=Incarnation,@ActualEpoch=Epoch,@Until=LeaseUntilUtc,@Generation=NextGeneration+1 FROM dcs.Clusters WITH(UPDLOCK,HOLDLOCK) WHERE ClusterId=@ClusterId AND LeaderNode=@Node;
 IF @Owner IS NULL OR @Owner<>@Incarnation OR @ActualEpoch<>@Epoch OR @Until<=SYSUTCDATETIME() THROW 51001,'Leadership not proven',1;
 SELECT @R1=MAX(CASE WHEN DatasetId=1 THEN RequestedRevision END),@R2=MAX(CASE WHEN DatasetId=2 THEN RequestedRevision END),@R3=MAX(CASE WHEN DatasetId=3 THEN RequestedRevision END) FROM dcs.RefreshIntents WITH(UPDLOCK,HOLDLOCK) WHERE ClusterId=@ClusterId;
 UPDATE dcs.Clusters SET NextGeneration=@Generation WHERE ClusterId=@ClusterId;
 INSERT dcs.Reservations(ClusterId,GenerationId,Epoch,Incarnation,Revision1,Revision2,Revision3) VALUES(@ClusterId,@Generation,@Epoch,@Incarnation,@R1,@R2,@R3);
 SELECT @Generation GenerationId;COMMIT;
END;
GO
CREATE OR ALTER PROCEDURE dcs.StartRefreshAttempt @ClusterId nvarchar(100),@Node nvarchar(200),@Incarnation uniqueidentifier,@Epoch bigint,@Generation bigint,@Dataset int=NULL AS
BEGIN
 SET NOCOUNT ON;SET XACT_ABORT ON;BEGIN TRAN;
 IF NOT EXISTS(SELECT 1 FROM dcs.Clusters WITH(UPDLOCK,HOLDLOCK) WHERE ClusterId=@ClusterId AND LeaderNode=@Node AND Incarnation=@Incarnation AND Epoch=@Epoch AND LeaseUntilUtc>SYSUTCDATETIME()) THROW 51001,'Leadership not proven',1;
 IF NOT EXISTS(SELECT 1 FROM dcs.Reservations WHERE ClusterId=@ClusterId AND GenerationId=@Generation AND Epoch=@Epoch AND Incarnation=@Incarnation) THROW 51002,'Reservation missing',1;
 IF @Dataset IS NOT NULL AND @Dataset NOT IN(1,2,3) THROW 51003,'Invalid dataset',1;
 INSERT dcs.RefreshAttempts(ClusterId,DatasetId,GenerationId,Epoch,TargetRevision,State)
 SELECT r.ClusterId,d.DatasetId,r.GenerationId,r.Epoch,CASE d.DatasetId WHEN 1 THEN r.Revision1 WHEN 2 THEN r.Revision2 ELSE r.Revision3 END,'building'
 FROM dcs.Reservations r CROSS JOIN(VALUES(1),(2),(3))d(DatasetId)
 WHERE r.ClusterId=@ClusterId AND r.GenerationId=@Generation AND (@Dataset IS NULL OR d.DatasetId=@Dataset)
 AND NOT EXISTS(SELECT 1 FROM dcs.RefreshAttempts a WHERE a.ClusterId=r.ClusterId AND a.GenerationId=r.GenerationId AND a.DatasetId=d.DatasetId);
 COMMIT;
END;
GO
CREATE OR ALTER PROCEDURE dcs.FailRefreshAttempt @ClusterId nvarchar(100),@Node nvarchar(200),@Incarnation uniqueidentifier,@Epoch bigint,@Generation bigint AS
BEGIN
 SET NOCOUNT ON;SET XACT_ABORT ON;BEGIN TRAN;
 IF NOT EXISTS(SELECT 1 FROM dcs.Clusters WITH(UPDLOCK,HOLDLOCK) WHERE ClusterId=@ClusterId AND LeaderNode=@Node AND Incarnation=@Incarnation AND Epoch=@Epoch AND LeaseUntilUtc>SYSUTCDATETIME()) THROW 51001,'Leadership not proven',1;
 UPDATE dcs.RefreshAttempts SET State='failed-retrying',ErrorCode='build_failed',CompletedUtc=SYSUTCDATETIME()
 WHERE ClusterId=@ClusterId AND GenerationId=@Generation AND Epoch=@Epoch AND State='building';
 COMMIT;
END;
GO
CREATE OR ALTER PROCEDURE dcs.Publish @ClusterId nvarchar(100),@Node nvarchar(200),@Incarnation uniqueidentifier,@Epoch bigint,@Generation bigint,@Manifest nvarchar(max) AS
BEGIN
 SET NOCOUNT ON;SET XACT_ABORT ON;BEGIN TRAN;
 DECLARE @Owner uniqueidentifier,@ActualEpoch bigint,@Until datetime2(3),@Head bigint,@Old nvarchar(max),@Identity uniqueidentifier;
 SELECT @Owner=Incarnation,@ActualEpoch=Epoch,@Until=LeaseUntilUtc,@Head=HeadGeneration,@Old=CommittedManifest,@Identity=IdentityId FROM dcs.Clusters WITH(UPDLOCK,HOLDLOCK) WHERE ClusterId=@ClusterId AND LeaderNode=@Node;
 IF @Owner IS NULL OR @Owner<>@Incarnation OR @ActualEpoch<>@Epoch OR @Until<=SYSUTCDATETIME() THROW 51001,'Leadership not proven',1;
 IF @Generation<=@Head OR NOT EXISTS(SELECT 1 FROM dcs.Reservations WHERE ClusterId=@ClusterId AND GenerationId=@Generation AND Epoch=@Epoch AND Incarnation=@Incarnation) THROW 51002,'Invalid reservation',1;
 IF ISJSON(@Manifest)<>1 OR TRY_CONVERT(uniqueidentifier,JSON_VALUE(@Manifest,'$.cluster_id')) IS NULL OR TRY_CONVERT(uniqueidentifier,JSON_VALUE(@Manifest,'$.cluster_id'))<>@Identity THROW 51003,'Invalid cluster identity',1;
 IF (SELECT COUNT(*) FROM OPENJSON(@Manifest,'$.snapshots'))<>3 THROW 51003,'Missing snapshots',1;
 IF EXISTS(SELECT dataset_id FROM OPENJSON(@Manifest,'$.snapshots') WITH(dataset_id int) GROUP BY dataset_id HAVING COUNT(*)<>1) THROW 51003,'Duplicate dataset',1;
 IF EXISTS(SELECT 1 FROM OPENJSON(@Manifest,'$.snapshots') WITH(dataset_id int,generation bigint,epoch bigint,schema_version int,byte_length bigint,sha256 varchar(64)) n WHERE dataset_id IS NULL OR dataset_id NOT IN(1,2,3) OR generation IS NULL OR generation<=0 OR generation>@Generation OR epoch IS NULL OR epoch<=0 OR schema_version IS NULL OR schema_version<>1 OR byte_length IS NULL OR byte_length<128 OR sha256 IS NULL OR LEN(sha256)<>64 OR (generation=@Generation AND epoch<>@Epoch)) THROW 51003,'Invalid generation',1;
 IF NOT EXISTS(SELECT 1 FROM OPENJSON(@Manifest,'$.snapshots') WITH(generation bigint) WHERE generation=@Generation) THROW 51003,'No replacement generation',1;
 IF @Old IS NOT NULL AND EXISTS(SELECT 1 FROM OPENJSON(@Manifest,'$.snapshots') WITH(dataset_id int,generation bigint) n JOIN OPENJSON(@Old,'$.snapshots') WITH(dataset_id int,generation bigint) o ON n.dataset_id=o.dataset_id WHERE n.generation<o.generation) THROW 51004,'Head regression',1;
 IF @Old IS NOT NULL AND EXISTS(SELECT 1 FROM OPENJSON(@Manifest,'$.snapshots') WITH(dataset_id int,generation bigint,sha256 varchar(64)) n JOIN OPENJSON(@Old,'$.snapshots') WITH(dataset_id int,generation bigint,sha256 varchar(64)) o ON n.dataset_id=o.dataset_id WHERE n.generation=o.generation AND n.sha256<>o.sha256) THROW 51004,'Immutable generation changed',1;
 INSERT dcs.Generations(ClusterId,GenerationId,Epoch,Manifest,NodeId) VALUES(@ClusterId,@Generation,@Epoch,@Manifest,@Node);
 UPDATE dcs.Clusters SET HeadGeneration=@Generation,CommittedManifest=@Manifest,UpdatedUtc=SYSUTCDATETIME() WHERE ClusterId=@ClusterId;
 UPDATE i SET SatisfiedRevision=CASE i.DatasetId WHEN 1 THEN r.Revision1 WHEN 2 THEN r.Revision2 ELSE r.Revision3 END
 FROM dcs.RefreshIntents i JOIN dcs.Reservations r ON r.ClusterId=i.ClusterId AND r.GenerationId=@Generation
 JOIN OPENJSON(@Manifest,'$.snapshots') WITH(dataset_id int,generation bigint) n ON n.dataset_id=i.DatasetId AND n.generation=@Generation
 WHERE i.ClusterId=@ClusterId;
 UPDATE o SET ActivationGeneration=@Generation FROM dcs.Operations o JOIN dcs.Reservations r ON r.ClusterId=o.ClusterId AND r.GenerationId=@Generation
 JOIN OPENJSON(@Manifest,'$.snapshots') WITH(dataset_id int,generation bigint) n ON n.dataset_id=o.DatasetId AND n.generation=@Generation
 WHERE o.ClusterId=@ClusterId AND o.ActivationGeneration IS NULL AND o.TargetRevision<=CASE o.DatasetId WHEN 1 THEN r.Revision1 WHEN 2 THEN r.Revision2 ELSE r.Revision3 END;
 UPDATE a SET State='committed',ErrorCode=NULL,CompletedUtc=SYSUTCDATETIME()
 FROM dcs.RefreshAttempts a JOIN OPENJSON(@Manifest,'$.snapshots') WITH(dataset_id int,generation bigint)n ON n.dataset_id=a.DatasetId AND n.generation=a.GenerationId
 WHERE a.ClusterId=@ClusterId AND a.GenerationId=@Generation;
 COMMIT;
END;
GO
CREATE OR ALTER PROCEDURE dcs.ApplyOperation @ClusterId nvarchar(100),@Node nvarchar(200),@Incarnation uniqueidentifier,@Epoch bigint,
 @Caller nvarchar(200),@Key nvarchar(200),@Fingerprint char(64),@Dataset int,@Action nvarchar(20),@Payload nvarchar(max) AS
BEGIN
 SET NOCOUNT ON;SET XACT_ABORT ON;BEGIN TRAN;
 DECLARE @Owner uniqueidentifier,@ActualEpoch bigint,@Until datetime2(3);
 SELECT @Owner=Incarnation,@ActualEpoch=Epoch,@Until=LeaseUntilUtc FROM dcs.Clusters WITH(UPDLOCK,HOLDLOCK) WHERE ClusterId=@ClusterId AND LeaderNode=@Node;
 IF @Owner IS NULL OR @Owner<>@Incarnation OR @ActualEpoch<>@Epoch OR @Until<=SYSUTCDATETIME() THROW 51001,'Leadership not proven',1;
 IF LEN(@Key)=0 OR LEN(@Caller)=0 OR @Dataset NOT IN(1,2,3) OR @Action NOT IN('create','update','delete','reload','reset') THROW 51005,'Invalid operation',1;
 IF EXISTS(SELECT 1 FROM dcs.Operations WITH(UPDLOCK,HOLDLOCK) WHERE ClusterId=@ClusterId AND Caller=@Caller AND IdempotencyKey=@Key)
 BEGIN
  IF EXISTS(SELECT 1 FROM dcs.Operations WHERE ClusterId=@ClusterId AND Caller=@Caller AND IdempotencyKey=@Key AND Fingerprint<>@Fingerprint) THROW 51006,'Idempotency key conflict',1;
  SELECT CONVERT(nvarchar(36),OperationId) OperationId,TargetRevision FROM dcs.Operations WHERE ClusterId=@ClusterId AND Caller=@Caller AND IdempotencyKey=@Key;COMMIT;RETURN;
 END;
 IF ISJSON(@Payload)<>1 THROW 51005,'Invalid payload',1;
 DECLARE @Account bigint=TRY_CONVERT(bigint,JSON_VALUE(@Payload,'$.account_number'));
 IF @Action IN('create','update','delete')
 BEGIN
  IF @Dataset IN(1,3) AND @Account IS NULL THROW 51005,'Account required',1;
  IF @Dataset=1
  BEGIN
   IF @Action='create' INSERT dcs.WealthClients(AccountNumber) VALUES(@Account);
   ELSE IF @Action='delete' DELETE dcs.WealthClients WHERE AccountNumber=@Account;
   ELSE THROW 51005,'Set does not support update',1;
  END;
  IF @Dataset=2
  BEGIN
   DECLARE @Lat float=TRY_CONVERT(float,JSON_VALUE(@Payload,'$.latitude')),@Lon float=TRY_CONVERT(float,JSON_VALUE(@Payload,'$.longitude')),@Acc bit=CASE JSON_VALUE(@Payload,'$.accurate') WHEN 'true' THEN 1 WHEN 'false' THEN 0 ELSE NULL END;
   IF @Lat IS NULL OR @Lon IS NULL OR @Acc IS NULL OR @Lat NOT BETWEEN -90 AND 90 OR @Lon NOT BETWEEN -180 AND 180 THROW 51005,'Invalid coordinates',1;
   IF @Lon=180 SET @Lon=-180;IF ABS(@Lat)=90 SET @Lon=0;
   IF @Action='create' INSERT dcs.GeoLocations VALUES(@Lat,@Lon,@Acc);
   ELSE IF @Action='delete' DELETE dcs.GeoLocations WHERE Latitude=@Lat AND Longitude=@Lon AND Accurate=@Acc;
   ELSE THROW 51005,'Set does not support update',1;
  END;
  IF @Dataset=3
  BEGIN
   IF @Action='delete' DELETE dcs.PaymentFrequency WHERE AccountNumber=@Account;
   ELSE
   BEGIN
    DECLARE @Profile int=TRY_CONVERT(int,JSON_VALUE(@Payload,'$.value.profile')),@Nid bigint=TRY_CONVERT(bigint,JSON_VALUE(@Payload,'$.value.nid')),
     @Exception int=TRY_CONVERT(int,JSON_VALUE(@Payload,'$.value.exception_code')),@Payments int=TRY_CONVERT(int,JSON_VALUE(@Payload,'$.value.payments_in_window')),
     @Guid uniqueidentifier=TRY_CONVERT(uniqueidentifier,JSON_VALUE(@Payload,'$.value.session_guid'));
    IF @Profile IS NULL OR @Nid IS NULL OR @Exception IS NULL OR @Payments IS NULL OR @Guid IS NULL THROW 51005,'Invalid payment value',1;
    IF @Action='create' INSERT dcs.PaymentFrequency VALUES(@Account,@Profile,@Nid,@Exception,@Payments,@Guid);
    ELSE BEGIN UPDATE dcs.PaymentFrequency SET Profile=@Profile,Nid=@Nid,ExceptionCode=@Exception,PaymentsInWindow=@Payments,SessionGuid=@Guid WHERE AccountNumber=@Account;IF @@ROWCOUNT=0 THROW 51007,'Item not found',1;END;
   END;
  END;
 END;
 UPDATE dcs.RefreshIntents SET RequestedRevision=RequestedRevision+1 WHERE ClusterId=@ClusterId AND DatasetId=@Dataset;
 DECLARE @Revision bigint=(SELECT RequestedRevision FROM dcs.RefreshIntents WHERE ClusterId=@ClusterId AND DatasetId=@Dataset),@Id uniqueidentifier=NEWID();
 INSERT dcs.Operations(OperationId,ClusterId,Caller,IdempotencyKey,Fingerprint,DatasetId,Action,TargetRevision,Epoch) VALUES(@Id,@ClusterId,@Caller,@Key,@Fingerprint,@Dataset,@Action,@Revision,@Epoch);
 SELECT CONVERT(nvarchar(36),@Id) OperationId,@Revision TargetRevision;COMMIT;
END;
GO
CREATE OR ALTER VIEW dcs.OperationStatus AS
 SELECT o.OperationId,o.ClusterId,o.Caller,o.DatasetId,o.Action,o.TargetRevision,i.SatisfiedRevision,o.ActivationGeneration,o.Epoch,o.CreatedUtc,
 a.GenerationId AttemptGeneration,a.StartedUtc AttemptStartedUtc,a.CompletedUtc AttemptCompletedUtc,
 CASE WHEN o.ActivationGeneration IS NOT NULL THEN 'committed'
 WHEN a.State='building' AND (a.Epoch<>c.Epoch OR c.LeaseUntilUtc<=SYSUTCDATETIME()) THEN 'failed-retrying'
 ELSE COALESCE(a.State,'pending') END State,
 CASE WHEN o.ActivationGeneration IS NOT NULL THEN NULL
 WHEN a.State='building' AND (a.Epoch<>c.Epoch OR c.LeaseUntilUtc<=SYSUTCDATETIME()) THEN 'authority_lost'
 ELSE a.ErrorCode END ErrorCode
 FROM dcs.Operations o JOIN dcs.RefreshIntents i ON i.ClusterId=o.ClusterId AND i.DatasetId=o.DatasetId
 JOIN dcs.Clusters c ON c.ClusterId=o.ClusterId
 OUTER APPLY(SELECT TOP(1) x.GenerationId,x.Epoch,x.State,x.ErrorCode,x.StartedUtc,x.CompletedUtc FROM dcs.RefreshAttempts x
 WHERE x.ClusterId=o.ClusterId AND x.DatasetId=o.DatasetId AND x.TargetRevision>=o.TargetRevision ORDER BY x.GenerationId DESC)a;
GO
IF DATABASE_PRINCIPAL_ID('dcs_cache_service') IS NULL CREATE ROLE dcs_cache_service AUTHORIZATION dbo;
REVOKE EXECUTE ON SCHEMA::dcs FROM dcs_cache_service;
GRANT EXECUTE ON OBJECT::dcs.Lease TO dcs_cache_service;
GRANT EXECUTE ON OBJECT::dcs.Reserve TO dcs_cache_service;
GRANT EXECUTE ON OBJECT::dcs.StartRefreshAttempt TO dcs_cache_service;
GRANT EXECUTE ON OBJECT::dcs.FailRefreshAttempt TO dcs_cache_service;
GRANT EXECUTE ON OBJECT::dcs.Publish TO dcs_cache_service;
GRANT EXECUTE ON OBJECT::dcs.ApplyOperation TO dcs_cache_service;
GRANT SELECT ON OBJECT::dcs.WealthClients TO dcs_cache_service;
GRANT SELECT ON OBJECT::dcs.GeoLocations TO dcs_cache_service;
GRANT SELECT ON OBJECT::dcs.PaymentFrequency TO dcs_cache_service;
GRANT SELECT ON OBJECT::dcs.RefreshIntents TO dcs_cache_service;
GRANT SELECT ON OBJECT::dcs.RefreshAttempts TO dcs_cache_service;
GRANT SELECT ON OBJECT::dcs.Operations TO dcs_cache_service;
GRANT SELECT ON OBJECT::dcs.OperationStatus TO dcs_cache_service;
GRANT SELECT ON OBJECT::dcs.Generations TO dcs_cache_service;
GO
