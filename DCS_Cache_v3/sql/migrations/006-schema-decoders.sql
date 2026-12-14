-- Versioned decoder registry; aliases must be proven by generated layout fingerprints.
DECLARE @Constraint sysname;
SELECT @Constraint=name FROM sys.check_constraints WHERE parent_object_id=OBJECT_ID('dcs.DatasetRegistry') AND definition LIKE '%SchemaVersion%';
IF @Constraint IS NOT NULL BEGIN DECLARE @DropSql nvarchar(max)=N'ALTER TABLE dcs.DatasetRegistry DROP CONSTRAINT '+QUOTENAME(@Constraint);EXEC(@DropSql);END;
ALTER TABLE dcs.DatasetRegistry ADD CONSTRAINT CK_DatasetRegistry_Version CHECK(DatasetId>0 AND SchemaVersion BETWEEN 1 AND 65535);
ALTER TABLE dcs.DatasetRegistry ADD Decoders nvarchar(max) NULL;
GO
UPDATE dcs.DatasetRegistry SET Decoders=N'[{"schema_version":'+CONVERT(varchar(10),SchemaVersion)+N',"definition":"'+DefinitionHash+N'"}]';
GO
-- Merge independently built datasets under the same fencing lock as publication.
-- Legacy callers still submit a complete head; new callers submit only replacements.
CREATE OR ALTER PROCEDURE dcs.Publish @ClusterId nvarchar(100),@Node nvarchar(200),@Incarnation uniqueidentifier,@Epoch bigint,@Generation bigint,@Manifest nvarchar(max),@Partial bit=0 AS
BEGIN
 SET NOCOUNT ON;SET XACT_ABORT ON;BEGIN TRAN;
 DECLARE @Owner uniqueidentifier,@ActualEpoch bigint,@Until datetime2(3),@Head bigint,@Old nvarchar(max),@Identity uniqueidentifier,@Merged nvarchar(max),@Snapshots nvarchar(max);
 SELECT @Owner=Incarnation,@ActualEpoch=Epoch,@Until=LeaseUntilUtc,@Head=HeadGeneration,@Old=CommittedManifest,@Identity=IdentityId FROM dcs.Clusters WITH(UPDLOCK,HOLDLOCK) WHERE ClusterId=@ClusterId AND LeaderNode=@Node;
 IF @Owner IS NULL OR @Owner<>@Incarnation OR @ActualEpoch<>@Epoch OR @Until<=SYSUTCDATETIME() THROW 51001,'Leadership not proven',1;
 IF @Generation<=@Head OR NOT EXISTS(SELECT 1 FROM dcs.Reservations WHERE ClusterId=@ClusterId AND GenerationId=@Generation AND Epoch=@Epoch AND Incarnation=@Incarnation) THROW 51002,'Invalid reservation',1;
 IF ISJSON(@Manifest)<>1 OR TRY_CONVERT(uniqueidentifier,JSON_VALUE(@Manifest,'$.cluster_id')) IS NULL OR TRY_CONVERT(uniqueidentifier,JSON_VALUE(@Manifest,'$.cluster_id'))<>@Identity THROW 51003,'Invalid cluster identity',1;
 IF (SELECT COUNT(*) FROM OPENJSON(@Manifest,'$.snapshots')) NOT BETWEEN 1 AND 32 THROW 51003,'Invalid snapshots',1;
 IF @Partial=0 AND (SELECT COUNT(*) FROM OPENJSON(@Manifest,'$.snapshots'))<>(SELECT COUNT(*) FROM dcs.ReservationRevisions WHERE ClusterId=@ClusterId AND GenerationId=@Generation) THROW 51003,'Missing snapshots',1;
 IF EXISTS(SELECT dataset_id FROM OPENJSON(@Manifest,'$.snapshots') WITH(dataset_id int) GROUP BY dataset_id HAVING COUNT(*)<>1) THROW 51003,'Duplicate dataset',1;
 IF EXISTS(SELECT 1 FROM OPENJSON(@Manifest,'$.snapshots') WITH(dataset_id int,generation bigint,epoch bigint,schema_version int,byte_length bigint,sha256 varchar(64)) n
 WHERE dataset_id IS NULL OR NOT EXISTS(SELECT 1 FROM dcs.ReservationRevisions r WHERE r.ClusterId=@ClusterId AND r.GenerationId=@Generation AND r.DatasetId=n.dataset_id)
 OR generation IS NULL OR generation<=0 OR generation>@Generation OR epoch IS NULL OR epoch<=0 OR schema_version IS NULL OR NOT EXISTS(SELECT 1 FROM dcs.DatasetRegistry registry CROSS APPLY OPENJSON(registry.Decoders) WITH(schema_version int) decoder WHERE registry.DatasetId=n.dataset_id AND decoder.schema_version=n.schema_version) OR byte_length IS NULL OR byte_length<128 OR sha256 IS NULL OR LEN(sha256)<>64 OR (generation=@Generation AND epoch<>@Epoch)
 OR (@Partial=1 AND generation<>@Generation)) THROW 51003,'Invalid generation',1;
 IF NOT EXISTS(SELECT 1 FROM OPENJSON(@Manifest,'$.snapshots') WITH(generation bigint) WHERE generation=@Generation) THROW 51003,'No replacement generation',1;
 -- Even a legacy full-head request may not rewrite or regress an unchanged entry.
 IF @Old IS NOT NULL AND EXISTS(SELECT 1 FROM OPENJSON(@Manifest,'$.snapshots') WITH(dataset_id int,generation bigint,sha256 varchar(64)) n JOIN OPENJSON(@Old,'$.snapshots') WITH(dataset_id int,generation bigint,sha256 varchar(64)) o ON n.dataset_id=o.dataset_id WHERE n.generation<o.generation OR (n.generation=o.generation AND n.sha256<>o.sha256)) THROW 51004,'Head regression or immutable generation changed',1;
 -- Carry forward the CURRENT SQL head, not a possibly stale node-local manifest.
 SELECT @Snapshots=N'['+STRING_AGG(CONVERT(nvarchar(max),Body),N',') WITHIN GROUP(ORDER BY DatasetId)+N']'
 FROM (
  SELECT TRY_CONVERT(int,JSON_VALUE(value,'$.dataset_id')) DatasetId,value Body FROM OPENJSON(@Manifest,'$.snapshots') WHERE TRY_CONVERT(bigint,JSON_VALUE(value,'$.generation'))=@Generation
  UNION ALL
  SELECT TRY_CONVERT(int,JSON_VALUE(o.value,'$.dataset_id')),o.value FROM OPENJSON(@Old,'$.snapshots') o
  WHERE NOT EXISTS(SELECT 1 FROM OPENJSON(@Manifest,'$.snapshots') n WHERE TRY_CONVERT(bigint,JSON_VALUE(n.value,'$.generation'))=@Generation AND JSON_VALUE(n.value,'$.dataset_id')=JSON_VALUE(o.value,'$.dataset_id'))
 ) entries;
 SET @Merged=JSON_MODIFY(@Manifest,'$.snapshots',JSON_QUERY(@Snapshots));
 INSERT dcs.Generations(ClusterId,GenerationId,Epoch,Manifest,NodeId) VALUES(@ClusterId,@Generation,@Epoch,@Merged,@Node);
 UPDATE dcs.Clusters SET HeadGeneration=@Generation,CommittedManifest=@Merged,UpdatedUtc=SYSUTCDATETIME() WHERE ClusterId=@ClusterId;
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
 SELECT @Merged Manifest;
END;
GO
