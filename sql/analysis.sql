-- Daily reconciliation rates and rolling seven observed business dates.
WITH daily AS (
 SELECT business_date, COUNT_BIG(*) AS order_keys,
 SUM(CASE WHEN status='MATCHED' THEN 1 ELSE 0 END) AS matched,
 SUM(exposure_paise) AS exposure_paise
 FROM dbo.reconciliation GROUP BY business_date
)
SELECT *, CAST(100.0*matched/NULLIF(order_keys,0) AS decimal(8,2)) AS match_rate_pct,
 SUM(exposure_paise) OVER(ORDER BY business_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)/100.0 AS rolling_exposure_inr
FROM daily ORDER BY business_date;

-- Rank exceptions within each calendar date; flags can overlap.
SELECT order_id,business_date,flags,exposure_paise/100.0 AS exposure_inr,
 DENSE_RANK() OVER(PARTITION BY business_date ORDER BY exposure_paise DESC) AS exposure_rank
FROM dbo.reconciliation WHERE status='EXCEPTION';

-- Verify source amounts against reconciliation totals (zero difference expected).
WITH raw AS (
 SELECT source,SUM(amount_paise) AS total FROM dbo.raw_valid GROUP BY source
), recon AS (
 SELECT 'orders' AS source,SUM(order_paise) AS total FROM dbo.reconciliation
 UNION ALL SELECT 'payments',SUM(payment_paise) FROM dbo.reconciliation
 UNION ALL SELECT 'settlements',SUM(settlement_paise) FROM dbo.reconciliation
)
SELECT r.source,r.total AS raw_total,c.total AS reconciled_total,r.total-c.total AS difference
FROM raw r JOIN recon c ON r.source=c.source;

EXEC dbo.usp_exception_queue '2026-01-01','2026-01-05';
