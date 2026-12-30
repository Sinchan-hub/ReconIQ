-- Run using a SQLite client on the locally generated state/demo.db.
WITH daily AS (
 SELECT business_date, COUNT(*) AS order_keys,
 SUM(status='MATCHED') AS matched, SUM(exposure_paise) AS exposure
 FROM reconciliation GROUP BY business_date
)
SELECT *, ROUND(100.0*matched/order_keys,2) AS match_rate_pct,
 SUM(exposure) OVER(ORDER BY business_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)/100.0 AS rolling_exposure_inr
FROM daily ORDER BY business_date;

SELECT order_id,flags,exposure_paise/100.0 AS exposure_inr,
 DENSE_RANK() OVER(ORDER BY exposure_paise DESC) AS exposure_rank
FROM reconciliation WHERE status='EXCEPTION' ORDER BY exposure_rank LIMIT 20;

SELECT source,SUM(total) AS received,SUM(accepted) AS accepted,SUM(rejected) AS rejected
FROM quality GROUP BY source;
