-- Explicit opt-in expiry. This procedure also fences abandoned local publication
-- requests while the caller holds exclusive node maintenance admission.
CREATE OR ALTER PROCEDURE dcs.RetainHistory
 @ClusterId nvarchar(100),@Node nvarchar(200),@Incarnation uniqueidentifier,@Epoch bigint,
 @HistorySeconds int=NULL,@RetrySeconds int=NULL,@KeepGenerations int=2,@Batch int=1000,@Pending nvarchar(max)=N'[]' AS
BEGIN
 SET NOCOUNT ON;SET XACT_ABORT ON;
 IF @KeepGenerations NOT BETWEEN 2 AND 100 OR @Batch NOT BETWEEN 1 AND 10000
 OR (@HistorySeconds IS NOT NULL AND (@RetrySeconds IS NULL OR @RetrySeconds<3600 OR @HistorySeconds<@RetrySeconds OR @HistorySeconds>315360000))
 OR ISJSON(@Pending)<>1 OR (SELECT COUNT(*) FROM OPENJSON(@Pending))>1024
 OR EXISTS(SELECT 1 FROM OPENJSON(@Pending) WHERE TRY_CONVERT(bigint,value) IS NULL OR TRY_CONVERT(bigint,value)<=0)
 THROW 51003,'Unsafe retention policy',1;
 BEGIN TRAN;
 DECLARE @Owner uniqueidentifier,@ActualEpoch bigint,@Until datetime2(3),@Head bigint,@Manifest nvarchar(max),@Operations int=0,@Attempts int=0,@Generations int=0,@Reservations int=0;
 SELECT @Owner=Incarnation,@ActualEpoch=Epoch,@Until=LeaseUntilUtc,@Head=HeadGeneration,@Manifest=CommittedManifest
 FROM dcs.Clusters WITH(UPDLOCK,HOLDLOCK) WHERE ClusterId=@ClusterId AND LeaderNode=@Node;
 IF @Owner IS NULL OR @Owner<>@Incarnation OR @ActualEpoch<>@Epoch OR @Until<=SYSUTCDATETIME() THROW 51001,'Leadership not proven',1;
 -- A publish already holding the same cluster lock commits before this point.
 -- Removing an uncommitted reservation makes any delayed publish fail closed.
 DELETE r FROM dcs.ReservationRevisions r JOIN OPENJSON(@Pending) p ON r.GenerationId=TRY_CONVERT(bigint,p.value)
 WHERE r.ClusterId=@ClusterId AND NOT EXISTS(SELECT 1 FROM dcs.Generations g WHERE g.ClusterId=r.ClusterId AND g.GenerationId=r.GenerationId);
 DELETE r FROM dcs.Reservations r JOIN OPENJSON(@Pending) p ON r.GenerationId=TRY_CONVERT(bigint,p.value)
 WHERE r.ClusterId=@ClusterId AND NOT EXISTS(SELECT 1 FROM dcs.Generations g WHERE g.ClusterId=r.ClusterId AND g.GenerationId=r.GenerationId);
 UPDATE a SET State='failed-retrying',ErrorCode='abandoned_publication',CompletedUtc=SYSUTCDATETIME()
 FROM dcs.RefreshAttempts a JOIN OPENJSON(@Pending) p ON a.GenerationId=TRY_CONVERT(bigint,p.value)
 WHERE a.ClusterId=@ClusterId AND a.State='building' AND NOT EXISTS(SELECT 1 FROM dcs.Generations g WHERE g.ClusterId=a.ClusterId AND g.GenerationId=a.GenerationId);
 IF @HistorySeconds IS NOT NULL
 BEGIN
  DECLARE @Cutoff datetime2(3)=DATEADD(second,-@HistorySeconds,SYSUTCDATETIME());
  DECLARE @Keep TABLE(GenerationId bigint PRIMARY KEY);
  INSERT @Keep SELECT DISTINCT generation FROM OPENJSON(@Manifest,'$.snapshots') WITH(generation bigint) WHERE generation IS NOT NULL;
  INSERT @Keep SELECT TOP(@KeepGenerations) g.GenerationId FROM dcs.Generations g WHERE g.ClusterId=@ClusterId AND NOT EXISTS(SELECT 1 FROM @Keep k WHERE k.GenerationId=g.GenerationId) ORDER BY g.GenerationId DESC;
  ;WITH versions AS(SELECT DISTINCT n.dataset_id,n.generation FROM dcs.Generations g CROSS APPLY OPENJSON(g.Manifest,'$.snapshots') WITH(dataset_id int,generation bigint)n WHERE g.ClusterId=@ClusterId), ranked AS(SELECT generation,ROW_NUMBER() OVER(PARTITION BY dataset_id ORDER BY generation DESC) Position FROM versions)
  INSERT @Keep SELECT DISTINCT generation FROM ranked r WHERE Position<=@KeepGenerations AND NOT EXISTS(SELECT 1 FROM @Keep k WHERE k.GenerationId=r.generation);
  DELETE TOP(@Batch) o FROM dcs.Operations o JOIN dcs.Generations g ON g.ClusterId=o.ClusterId AND g.GenerationId=o.ActivationGeneration
  WHERE o.ClusterId=@ClusterId AND o.CreatedUtc<@Cutoff AND g.CommittedUtc<@Cutoff;
  SET @Operations=@@ROWCOUNT;
  DELETE TOP(@Batch) a FROM dcs.RefreshAttempts a WHERE a.ClusterId=@ClusterId AND a.CompletedUtc<@Cutoff AND a.State<>'building'
  AND NOT EXISTS(SELECT 1 FROM @Keep k WHERE k.GenerationId=a.GenerationId)
  AND NOT EXISTS(SELECT 1 FROM dcs.Operations o WHERE o.ClusterId=a.ClusterId AND (o.ActivationGeneration=a.GenerationId OR (o.DatasetId=a.DatasetId AND o.ActivationGeneration IS NULL)));
  SET @Attempts=@@ROWCOUNT;
  DELETE TOP(@Batch) g FROM dcs.Generations g WHERE g.ClusterId=@ClusterId AND g.CommittedUtc<@Cutoff
  AND NOT EXISTS(SELECT 1 FROM @Keep k WHERE k.GenerationId=g.GenerationId)
  AND NOT EXISTS(SELECT 1 FROM dcs.Operations o WHERE o.ClusterId=g.ClusterId AND o.ActivationGeneration=g.GenerationId)
  AND NOT EXISTS(SELECT 1 FROM dcs.RefreshAttempts a WHERE a.ClusterId=g.ClusterId AND a.GenerationId=g.GenerationId);
  SET @Generations=@@ROWCOUNT;
  DECLARE @Expired TABLE(GenerationId bigint PRIMARY KEY);
  INSERT @Expired SELECT TOP(@Batch) r.GenerationId FROM dcs.Reservations r WHERE r.ClusterId=@ClusterId AND r.CreatedUtc<@Cutoff
  AND r.GenerationId<>@Head AND NOT EXISTS(SELECT 1 FROM @Keep k WHERE k.GenerationId=r.GenerationId)
  AND NOT EXISTS(SELECT 1 FROM dcs.Generations g WHERE g.ClusterId=r.ClusterId AND g.GenerationId=r.GenerationId)
  AND NOT EXISTS(SELECT 1 FROM dcs.RefreshAttempts a WHERE a.ClusterId=r.ClusterId AND a.GenerationId=r.GenerationId AND (a.State='building' OR a.CompletedUtc IS NULL OR a.CompletedUtc>=@Cutoff));
  DELETE r FROM dcs.ReservationRevisions r JOIN @Expired e ON e.GenerationId=r.GenerationId WHERE r.ClusterId=@ClusterId;
  DELETE r FROM dcs.Reservations r JOIN @Expired e ON e.GenerationId=r.GenerationId WHERE r.ClusterId=@ClusterId;
  SET @Reservations=@@ROWCOUNT;
 END;
 COMMIT;
 SELECT @Operations OperationsRemoved,@Attempts AttemptsRemoved,@Generations GenerationsRemoved,@Reservations ReservationsRemoved;
END;
GO
GRANT EXECUTE ON OBJECT::dcs.RetainHistory TO dcs_cache_service;
GO
