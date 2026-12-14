USE DcsDemo;
SET NOCOUNT ON;
SET XACT_ABORT ON;
BEGIN TRANSACTION;
EXEC dbo.StoreTransaction -1,N'__sql_smoke__',N'Smoke test',123,N'__sql_smoke__',0,0;
EXEC dbo.StoreTransaction -2,N'__sql_smoke__',N'Smoke test',123,N'__sql_smoke__',0,0;
IF (SELECT COUNT(*) FROM dbo.Transactions WHERE KafkaTopic=N'__sql_smoke__') <> 1
    THROW 51000, 'Stored procedure replay check failed', 1;
ROLLBACK;
PRINT 'PASS: transactional stored procedure inserts once and skips replay; smoke rows rolled back';
