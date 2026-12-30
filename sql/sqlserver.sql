-- Run in ReconIQ database. Idempotent objects, no secrets.
IF OBJECT_ID('dbo.reconciliation','U') IS NULL
CREATE TABLE dbo.reconciliation (
 order_id varchar(80) PRIMARY KEY, business_date date NOT NULL,
 order_rows int NOT NULL, payment_rows int NOT NULL, settlement_rows int NOT NULL,
 order_paise bigint NOT NULL, payment_paise bigint NOT NULL, settlement_paise bigint NOT NULL,
 exposure_paise bigint NOT NULL, status varchar(20) NOT NULL, flags varchar(512) NOT NULL,
 priority varchar(20) NOT NULL, robust_z float NOT NULL, anomaly bit NOT NULL
);
IF OBJECT_ID('dbo.quality','U') IS NULL
CREATE TABLE dbo.quality(run_id varchar(32), path nvarchar(400), source varchar(20), total int, accepted int, rejected int, completeness_pct float, validity_pct float, uniqueness_pct float, quality_pct float, PRIMARY KEY(run_id,path));
IF OBJECT_ID('dbo.audit','U') IS NULL
CREATE TABLE dbo.audit(run_id varchar(32) PRIMARY KEY, started varchar(40), ended varchar(40), status varchar(20), files int, accepted int, rejected int, error nvarchar(max));
IF OBJECT_ID('dbo.rejected','U') IS NULL
CREATE TABLE dbo.rejected(run_id varchar(32), path nvarchar(400), line int, source varchar(20), reason varchar(512), payload nvarchar(max), PRIMARY KEY(run_id,path,line));
IF OBJECT_ID('dbo.manifest','U') IS NULL
CREATE TABLE dbo.manifest(path nvarchar(400) PRIMARY KEY, sha256 char(64), run_id varchar(32));
IF OBJECT_ID('dbo.raw_valid','U') IS NULL
CREATE TABLE dbo.raw_valid(source varchar(20),row_id varchar(80),order_id varchar(80),business_date date,amount_paise bigint,payment_id varchar(80),channel varchar(80),PRIMARY KEY(source,row_id));
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name='IX_recon_date_status' AND object_id=OBJECT_ID('dbo.reconciliation'))
CREATE INDEX IX_recon_date_status ON dbo.reconciliation(business_date,status) INCLUDE(exposure_paise,order_paise);
GO
CREATE OR ALTER VIEW dbo.v_daily_kpis AS
SELECT business_date,COUNT_BIG(*) AS order_keys,
SUM(CASE WHEN status='MATCHED' THEN 1 ELSE 0 END) AS matched,
SUM(order_paise) AS order_paise,SUM(payment_paise) AS payment_paise,
SUM(settlement_paise) AS settlement_paise,SUM(exposure_paise) AS exposure_paise
FROM dbo.reconciliation GROUP BY business_date;
GO
CREATE OR ALTER PROCEDURE dbo.usp_exception_queue @FromDate date, @ToDate date
AS
BEGIN
 SET NOCOUNT ON;
 SELECT order_id,business_date,flags,priority,exposure_paise
 FROM dbo.reconciliation WHERE status='EXCEPTION' AND business_date BETWEEN @FromDate AND @ToDate
 ORDER BY CASE priority WHEN 'HIGH' THEN 0 ELSE 1 END,exposure_paise DESC,order_id;
END;
GO
