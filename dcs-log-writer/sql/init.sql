IF DB_ID('DcsDemo') IS NULL CREATE DATABASE DcsDemo;
GO
USE DcsDemo;
GO
IF OBJECT_ID('dbo.DomainKeys') IS NULL
    CREATE SEQUENCE dbo.DomainKeys AS bigint START WITH 1 INCREMENT BY 1;
IF OBJECT_ID('dbo.Transactions') IS NULL
CREATE TABLE dbo.Transactions (
    Id bigint NOT NULL PRIMARY KEY,
    EventId nvarchar(100) NOT NULL UNIQUE,
    Customer nvarchar(100) NOT NULL,
    AmountMinor bigint NOT NULL CHECK (AmountMinor >= 0),
    KafkaTopic nvarchar(200) COLLATE Latin1_General_100_BIN2 NOT NULL,
    KafkaPartition int NOT NULL,
    KafkaOffset bigint NOT NULL,
    StoredAt datetime2 NOT NULL DEFAULT SYSUTCDATETIME(),
    UNIQUE(KafkaTopic, KafkaPartition, KafkaOffset)
);
GO
CREATE OR ALTER PROCEDURE dbo.StoreTransaction
    @Id bigint, @EventId nvarchar(100), @Customer nvarchar(100), @AmountMinor bigint,
    @Topic nvarchar(200), @Partition int, @Offset bigint
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    BEGIN TRANSACTION;
    IF NOT EXISTS (SELECT 1 FROM dbo.Transactions WITH (UPDLOCK, HOLDLOCK)
                   WHERE KafkaTopic=@Topic AND KafkaPartition=@Partition AND KafkaOffset=@Offset)
        INSERT dbo.Transactions(Id,EventId,Customer,AmountMinor,KafkaTopic,KafkaPartition,KafkaOffset)
        VALUES(@Id,@EventId,@Customer,@AmountMinor,@Topic,@Partition,@Offset);
    COMMIT;
END;
GO
IF OBJECT_ID('dbo.IngestionReceipts') IS NULL
BEGIN
    CREATE TABLE dbo.IngestionReceipts (
        Topic nvarchar(200) COLLATE Latin1_General_100_BIN2 NOT NULL, PartitionId int NOT NULL, OffsetId bigint NOT NULL,
        StoredAt datetime2 NOT NULL DEFAULT SYSUTCDATETIME(),
        CONSTRAINT PK_IngestionReceipts PRIMARY KEY(Topic,PartitionId,OffsetId)
    );
    INSERT dbo.IngestionReceipts(Topic,PartitionId,OffsetId)
    SELECT KafkaTopic,KafkaPartition,KafkaOffset FROM dbo.Transactions;
END;
GO
IF TYPE_ID('dbo.DemoTransactionTvp') IS NULL
EXEC('CREATE TYPE dbo.DemoTransactionTvp AS TABLE (
    Id bigint NOT NULL, EventId nvarchar(100) NOT NULL, Customer nvarchar(100) NOT NULL, AmountMinor bigint NOT NULL,
    KafkaTopic nvarchar(200) NOT NULL, KafkaPartition int NOT NULL, KafkaOffset bigint NOT NULL
)');
GO
CREATE OR ALTER PROCEDURE dbo.IngestDemoBatch @transactions dbo.DemoTransactionTvp READONLY
AS
BEGIN
    SET NOCOUNT ON;
    INSERT dbo.Transactions(Id,EventId,Customer,AmountMinor,KafkaTopic,KafkaPartition,KafkaOffset)
    SELECT Id,EventId,Customer,AmountMinor,KafkaTopic,KafkaPartition,KafkaOffset FROM @transactions;
END;
GO
IF OBJECT_ID('dbo.CardTransactions') IS NULL
CREATE TABLE dbo.CardTransactions (
    transaction_id bigint PRIMARY KEY, external_txn_id nvarchar(100) NOT NULL,
    currency nvarchar(3) NOT NULL, gross_amount decimal(19,4) NOT NULL, occurred_at datetimeoffset NOT NULL
);
IF OBJECT_ID('dbo.Payments') IS NULL
CREATE TABLE dbo.Payments (
    payment_id bigint PRIMARY KEY, transaction_id bigint NOT NULL REFERENCES dbo.CardTransactions(transaction_id),
    external_payment_id nvarchar(100) NOT NULL, rail nvarchar(50) NOT NULL, amount decimal(19,4) NOT NULL
);
IF OBJECT_ID('dbo.Beneficiaries') IS NULL
CREATE TABLE dbo.Beneficiaries (
    beneficiary_id bigint PRIMARY KEY, payment_id bigint NOT NULL REFERENCES dbo.Payments(payment_id),
    account_token nvarchar(100) NOT NULL, share_amount decimal(19,4) NOT NULL
);
GO
IF TYPE_ID('dbo.CardTransactionTvp') IS NULL
EXEC('CREATE TYPE dbo.CardTransactionTvp AS TABLE (
    transaction_id bigint NOT NULL, external_txn_id nvarchar(100) NOT NULL,
    currency nvarchar(3) NOT NULL, gross_amount decimal(19,4) NOT NULL, occurred_at datetimeoffset NOT NULL
)');
IF TYPE_ID('dbo.PaymentTvp') IS NULL
EXEC('CREATE TYPE dbo.PaymentTvp AS TABLE (
    payment_id bigint NOT NULL, transaction_id bigint NOT NULL,
    external_payment_id nvarchar(100) NOT NULL, rail nvarchar(50) NOT NULL, amount decimal(19,4) NOT NULL
)');
IF TYPE_ID('dbo.BeneficiaryTvp') IS NULL
EXEC('CREATE TYPE dbo.BeneficiaryTvp AS TABLE (
    beneficiary_id bigint NOT NULL, payment_id bigint NOT NULL,
    account_token nvarchar(100) NOT NULL, share_amount decimal(19,4) NOT NULL
)');
GO
CREATE OR ALTER PROCEDURE dbo.IngestPaymentGraph
    @transactions dbo.CardTransactionTvp READONLY, @payments dbo.PaymentTvp READONLY, @beneficiaries dbo.BeneficiaryTvp READONLY
AS
BEGIN
    SET NOCOUNT ON;
    INSERT dbo.CardTransactions SELECT transaction_id,external_txn_id,currency,gross_amount,occurred_at FROM @transactions;
    INSERT dbo.Payments SELECT payment_id,transaction_id,external_payment_id,rail,amount FROM @payments;
    INSERT dbo.Beneficiaries SELECT beneficiary_id,payment_id,account_token,share_amount FROM @beneficiaries;
END;
GO
-- Upgrade older test installations without deleting their receipts or domain rows.
-- Native TDS TVPs carry coordinates and row ownership as typed columns too.
IF TYPE_ID('dbo.IngestionBatchReceiptTvp') IS NULL
    EXEC('CREATE TYPE dbo.IngestionBatchReceiptTvp AS TABLE (BatchIndex int NOT NULL PRIMARY KEY, Topic nvarchar(200) COLLATE Latin1_General_100_BIN2 NOT NULL, PartitionId int NOT NULL, OffsetId bigint NOT NULL)');
IF TYPE_ID('dbo.IngestionBatchRowTvp') IS NULL
    EXEC('CREATE TYPE dbo.IngestionBatchRowTvp AS TABLE (RowKey bigint NOT NULL PRIMARY KEY, BatchIndex int NOT NULL)');
GO
-- Kafka topic names are case-sensitive; receipt uniqueness must use the same semantics.
IF EXISTS (SELECT 1 FROM sys.columns WHERE object_id=OBJECT_ID('dbo.IngestionReceipts') AND name='Topic' AND collation_name<>'Latin1_General_100_BIN2')
BEGIN
    ALTER TABLE dbo.IngestionReceipts DROP CONSTRAINT PK_IngestionReceipts;
    ALTER TABLE dbo.IngestionReceipts ALTER COLUMN Topic nvarchar(200) COLLATE Latin1_General_100_BIN2 NOT NULL;
    ALTER TABLE dbo.IngestionReceipts ADD CONSTRAINT PK_IngestionReceipts PRIMARY KEY(Topic,PartitionId,OffsetId);
END;
IF EXISTS (SELECT 1 FROM sys.columns WHERE object_id=OBJECT_ID('dbo.Transactions') AND name='KafkaTopic' AND collation_name<>'Latin1_General_100_BIN2')
BEGIN
    DECLARE @sourceConstraint sysname;
    SELECT TOP(1) @sourceConstraint=kc.name FROM sys.key_constraints kc
    JOIN sys.index_columns ic ON ic.object_id=kc.parent_object_id AND ic.index_id=kc.unique_index_id
    JOIN sys.columns c ON c.object_id=ic.object_id AND c.column_id=ic.column_id
    WHERE kc.parent_object_id=OBJECT_ID('dbo.Transactions') AND kc.type='UQ' AND c.name='KafkaTopic';
    DECLARE @alterSource nvarchar(4000)=N'ALTER TABLE dbo.Transactions DROP CONSTRAINT '+QUOTENAME(@sourceConstraint);
    IF @sourceConstraint IS NOT NULL EXEC sys.sp_executesql @alterSource;
    ALTER TABLE dbo.Transactions ALTER COLUMN KafkaTopic nvarchar(200) COLLATE Latin1_General_100_BIN2 NOT NULL;
    ALTER TABLE dbo.Transactions ADD CONSTRAINT UQ_Transactions_KafkaSource UNIQUE(KafkaTopic,KafkaPartition,KafkaOffset);
END;
GO
