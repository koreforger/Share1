-- Operator registration is separate from schema migration and source provisioning.
CREATE TABLE dcs.DatasetRegistry(DatasetId int NOT NULL PRIMARY KEY,Name nvarchar(128) NOT NULL UNIQUE,
 SchemaVersion int NOT NULL,DefinitionHash char(64) NOT NULL,CHECK(DatasetId>0 AND SchemaVersion=1));
CREATE TABLE dcs.ContractState(Id int NOT NULL PRIMARY KEY CHECK(Id=1),ContractHash char(64) NOT NULL);
GO
CREATE OR ALTER PROCEDURE dcs.Lease @ClusterId nvarchar(100),@Node nvarchar(200),@Url nvarchar(1000),@Incarnation uniqueidentifier,@Seconds int,@ContractHash char(64)=NULL AS
BEGIN
 SET NOCOUNT ON;SET XACT_ABORT ON;BEGIN TRAN;
 IF @Seconds<3 OR @Seconds>300 THROW 51000,'Invalid lease duration',1;
 -- Shared transaction lock orders registration before authority locks.
 IF @ContractHash IS NULL OR NOT EXISTS(SELECT 1 FROM dcs.ContractState WITH(HOLDLOCK) WHERE Id=1 AND ContractHash=@ContractHash) THROW 51010,'Compiled contract is not registered',1;
 IF NOT EXISTS(SELECT 1 FROM dcs.DatasetRegistry) THROW 51010,'Dataset registry is empty',1;
 IF NOT EXISTS(SELECT 1 FROM dcs.Clusters WITH(UPDLOCK,HOLDLOCK) WHERE ClusterId=@ClusterId)
 BEGIN
  INSERT dcs.Clusters(ClusterId) VALUES(@ClusterId);
  INSERT dcs.RefreshIntents(ClusterId,DatasetId) SELECT @ClusterId,DatasetId FROM dcs.DatasetRegistry;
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
CREATE OR ALTER PROCEDURE dcs.ApplyOperation @ClusterId nvarchar(100),@Node nvarchar(200),@Incarnation uniqueidentifier,@Epoch bigint,
 @Caller nvarchar(200),@Key nvarchar(200),@Fingerprint char(64),@Dataset int,@Action nvarchar(20),@Payload nvarchar(max) AS
BEGIN
 SET NOCOUNT ON;SET XACT_ABORT ON;BEGIN TRAN;
 DECLARE @Owner uniqueidentifier,@ActualEpoch bigint,@Until datetime2(3);
 SELECT @Owner=Incarnation,@ActualEpoch=Epoch,@Until=LeaseUntilUtc FROM dcs.Clusters WITH(UPDLOCK,HOLDLOCK) WHERE ClusterId=@ClusterId AND LeaderNode=@Node;
 IF @Owner IS NULL OR @Owner<>@Incarnation OR @ActualEpoch<>@Epoch OR @Until<=SYSUTCDATETIME() THROW 51001,'Leadership not proven',1;
 IF LEN(@Key)=0 OR LEN(@Caller)=0 OR NOT EXISTS(SELECT 1 FROM dcs.DatasetRegistry WHERE DatasetId=@Dataset) OR @Action NOT IN('create','update','delete','reload','reset') THROW 51005,'Invalid operation',1;
 IF EXISTS(SELECT 1 FROM dcs.Operations WITH(UPDLOCK,HOLDLOCK) WHERE ClusterId=@ClusterId AND Caller=@Caller AND IdempotencyKey=@Key)
 BEGIN
  IF EXISTS(SELECT 1 FROM dcs.Operations WHERE ClusterId=@ClusterId AND Caller=@Caller AND IdempotencyKey=@Key AND Fingerprint<>@Fingerprint) THROW 51006,'Idempotency key conflict',1;
  SELECT CONVERT(nvarchar(36),OperationId) OperationId,TargetRevision FROM dcs.Operations WHERE ClusterId=@ClusterId AND Caller=@Caller AND IdempotencyKey=@Key;COMMIT;RETURN;
 END;
 IF ISJSON(@Payload)<>1 THROW 51005,'Invalid payload',1;
 IF @Action IN('create','update','delete') EXEC dcs.ApplySourceMutation @Dataset,@Action,@Payload;
 UPDATE dcs.RefreshIntents SET RequestedRevision=RequestedRevision+1 WHERE ClusterId=@ClusterId AND DatasetId=@Dataset;
 IF @@ROWCOUNT<>1 THROW 51005,'Dataset intent missing',1;
 DECLARE @Revision bigint=(SELECT RequestedRevision FROM dcs.RefreshIntents WHERE ClusterId=@ClusterId AND DatasetId=@Dataset),@Id uniqueidentifier=NEWID();
 INSERT dcs.Operations(OperationId,ClusterId,Caller,IdempotencyKey,Fingerprint,DatasetId,Action,TargetRevision,Epoch) VALUES(@Id,@ClusterId,@Caller,@Key,@Fingerprint,@Dataset,@Action,@Revision,@Epoch);
 SELECT CONVERT(nvarchar(36),@Id) OperationId,@Revision TargetRevision;COMMIT;
END;
GO
