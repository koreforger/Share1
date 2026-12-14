-- Normalize captured revisions without rewriting immutable migration001.
-- Keep legacy columns for historical inspection; new procedures never read them.
CREATE TABLE dcs.ReservationRevisions(
 ClusterId nvarchar(100) NOT NULL,GenerationId bigint NOT NULL,DatasetId int NOT NULL,TargetRevision bigint NOT NULL,
 PRIMARY KEY(ClusterId,GenerationId,DatasetId),
 FOREIGN KEY(ClusterId,GenerationId) REFERENCES dcs.Reservations(ClusterId,GenerationId),
 CHECK(DatasetId>0 AND TargetRevision>=0));
INSERT dcs.ReservationRevisions(ClusterId,GenerationId,DatasetId,TargetRevision)
 SELECT r.ClusterId,r.GenerationId,d.DatasetId,d.TargetRevision
 FROM dcs.Reservations r CROSS APPLY(VALUES(1,r.Revision1),(2,r.Revision2),(3,r.Revision3))d(DatasetId,TargetRevision);
ALTER TABLE dcs.Reservations ADD CONSTRAINT DF_DcsReservationLegacy1 DEFAULT(0) FOR Revision1;
ALTER TABLE dcs.Reservations ADD CONSTRAINT DF_DcsReservationLegacy2 DEFAULT(0) FOR Revision2;
ALTER TABLE dcs.Reservations ADD CONSTRAINT DF_DcsReservationLegacy3 DEFAULT(0) FOR Revision3;
GO
CREATE OR ALTER PROCEDURE dcs.Reserve @ClusterId nvarchar(100),@Node nvarchar(200),@Incarnation uniqueidentifier,@Epoch bigint AS
BEGIN
 SET NOCOUNT ON;SET XACT_ABORT ON;BEGIN TRAN;
 DECLARE @Owner uniqueidentifier,@ActualEpoch bigint,@Until datetime2(3),@Generation bigint;
 SELECT @Owner=Incarnation,@ActualEpoch=Epoch,@Until=LeaseUntilUtc,@Generation=NextGeneration+1 FROM dcs.Clusters WITH(UPDLOCK,HOLDLOCK) WHERE ClusterId=@ClusterId AND LeaderNode=@Node;
 IF @Owner IS NULL OR @Owner<>@Incarnation OR @ActualEpoch<>@Epoch OR @Until<=SYSUTCDATETIME() THROW 51001,'Leadership not proven',1;
 UPDATE dcs.Clusters SET NextGeneration=@Generation WHERE ClusterId=@ClusterId;
 INSERT dcs.Reservations(ClusterId,GenerationId,Epoch,Incarnation) VALUES(@ClusterId,@Generation,@Epoch,@Incarnation);
 INSERT dcs.ReservationRevisions(ClusterId,GenerationId,DatasetId,TargetRevision)
 SELECT ClusterId,@Generation,DatasetId,RequestedRevision FROM dcs.RefreshIntents WITH(UPDLOCK,HOLDLOCK) WHERE ClusterId=@ClusterId;
 IF @@ROWCOUNT=0 THROW 51003,'Dataset registry is empty',1;
 SELECT @Generation GenerationId;COMMIT;
END;
GO
CREATE OR ALTER PROCEDURE dcs.StartRefreshAttempt @ClusterId nvarchar(100),@Node nvarchar(200),@Incarnation uniqueidentifier,@Epoch bigint,@Generation bigint,@Dataset int=NULL AS
BEGIN
 SET NOCOUNT ON;SET XACT_ABORT ON;BEGIN TRAN;
 IF NOT EXISTS(SELECT 1 FROM dcs.Clusters WITH(UPDLOCK,HOLDLOCK) WHERE ClusterId=@ClusterId AND LeaderNode=@Node AND Incarnation=@Incarnation AND Epoch=@Epoch AND LeaseUntilUtc>SYSUTCDATETIME()) THROW 51001,'Leadership not proven',1;
 IF NOT EXISTS(SELECT 1 FROM dcs.Reservations WHERE ClusterId=@ClusterId AND GenerationId=@Generation AND Epoch=@Epoch AND Incarnation=@Incarnation) THROW 51002,'Reservation missing',1;
 IF @Dataset IS NOT NULL AND NOT EXISTS(SELECT 1 FROM dcs.ReservationRevisions WHERE ClusterId=@ClusterId AND GenerationId=@Generation AND DatasetId=@Dataset) THROW 51003,'Invalid dataset',1;
 INSERT dcs.RefreshAttempts(ClusterId,DatasetId,GenerationId,Epoch,TargetRevision,State)
 SELECT r.ClusterId,r.DatasetId,r.GenerationId,@Epoch,r.TargetRevision,'building'
 FROM dcs.ReservationRevisions r
 WHERE r.ClusterId=@ClusterId AND r.GenerationId=@Generation AND (@Dataset IS NULL OR r.DatasetId=@Dataset)
 AND NOT EXISTS(SELECT 1 FROM dcs.RefreshAttempts a WHERE a.ClusterId=r.ClusterId AND a.GenerationId=r.GenerationId AND a.DatasetId=r.DatasetId);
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
 IF (SELECT COUNT(*) FROM OPENJSON(@Manifest,'$.snapshots'))<>(SELECT COUNT(*) FROM dcs.ReservationRevisions WHERE ClusterId=@ClusterId AND GenerationId=@Generation) THROW 51003,'Missing snapshots',1;
 IF EXISTS(SELECT dataset_id FROM OPENJSON(@Manifest,'$.snapshots') WITH(dataset_id int) GROUP BY dataset_id HAVING COUNT(*)<>1) THROW 51003,'Duplicate dataset',1;
 IF EXISTS(SELECT 1 FROM OPENJSON(@Manifest,'$.snapshots') WITH(dataset_id int,generation bigint,epoch bigint,schema_version int,byte_length bigint,sha256 varchar(64)) n
 WHERE dataset_id IS NULL OR NOT EXISTS(SELECT 1 FROM dcs.ReservationRevisions r WHERE r.ClusterId=@ClusterId AND r.GenerationId=@Generation AND r.DatasetId=n.dataset_id)
 OR generation IS NULL OR generation<=0 OR generation>@Generation OR epoch IS NULL OR epoch<=0 OR schema_version IS NULL OR schema_version<>1 OR byte_length IS NULL OR byte_length<128 OR sha256 IS NULL OR LEN(sha256)<>64 OR (generation=@Generation AND epoch<>@Epoch)) THROW 51003,'Invalid generation',1;
 IF NOT EXISTS(SELECT 1 FROM OPENJSON(@Manifest,'$.snapshots') WITH(generation bigint) WHERE generation=@Generation) THROW 51003,'No replacement generation',1;
 IF @Old IS NOT NULL AND EXISTS(SELECT 1 FROM OPENJSON(@Manifest,'$.snapshots') WITH(dataset_id int,generation bigint) n JOIN OPENJSON(@Old,'$.snapshots') WITH(dataset_id int,generation bigint) o ON n.dataset_id=o.dataset_id WHERE n.generation<o.generation) THROW 51004,'Head regression',1;
 IF @Old IS NOT NULL AND EXISTS(SELECT 1 FROM OPENJSON(@Manifest,'$.snapshots') WITH(dataset_id int,generation bigint,sha256 varchar(64)) n JOIN OPENJSON(@Old,'$.snapshots') WITH(dataset_id int,generation bigint,sha256 varchar(64)) o ON n.dataset_id=o.dataset_id WHERE n.generation=o.generation AND n.sha256<>o.sha256) THROW 51004,'Immutable generation changed',1;
 INSERT dcs.Generations(ClusterId,GenerationId,Epoch,Manifest,NodeId) VALUES(@ClusterId,@Generation,@Epoch,@Manifest,@Node);
 UPDATE dcs.Clusters SET HeadGeneration=@Generation,CommittedManifest=@Manifest,UpdatedUtc=SYSUTCDATETIME() WHERE ClusterId=@ClusterId;
 UPDATE i SET SatisfiedRevision=r.TargetRevision
 FROM dcs.RefreshIntents i JOIN dcs.ReservationRevisions r ON r.ClusterId=i.ClusterId AND r.DatasetId=i.DatasetId AND r.GenerationId=@Generation
 JOIN OPENJSON(@Manifest,'$.snapshots') WITH(dataset_id int,generation bigint) n ON n.dataset_id=i.DatasetId AND n.generation=@Generation
 WHERE i.ClusterId=@ClusterId;
 UPDATE o SET ActivationGeneration=@Generation FROM dcs.Operations o JOIN dcs.ReservationRevisions r ON r.ClusterId=o.ClusterId AND r.DatasetId=o.DatasetId AND r.GenerationId=@Generation
 JOIN OPENJSON(@Manifest,'$.snapshots') WITH(dataset_id int,generation bigint) n ON n.dataset_id=o.DatasetId AND n.generation=@Generation
 WHERE o.ClusterId=@ClusterId AND o.ActivationGeneration IS NULL AND o.TargetRevision<=r.TargetRevision;
 UPDATE a SET State='committed',ErrorCode=NULL,CompletedUtc=SYSUTCDATETIME()
 FROM dcs.RefreshAttempts a JOIN OPENJSON(@Manifest,'$.snapshots') WITH(dataset_id int,generation bigint)n ON n.dataset_id=a.DatasetId AND n.generation=a.GenerationId
 WHERE a.ClusterId=@ClusterId AND a.GenerationId=@Generation;
 COMMIT;
END;
GO
