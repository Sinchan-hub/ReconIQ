# Power BI Desktop: build two report pages

The ZIP contains real CSV exports from the pipeline, not a PBIX file. Power BI Desktop is a separate Windows application; these steps have not been executed in Power BI.

1. Open Power BI Desktop, Get data > Text/CSV. Import outputs/reconciliation.csv, daily_kpis.csv, quality.csv and audit.csv. Prefer the reconciliation fact for all transaction visuals; daily_kpis is a separate aggregated fact, not a table to join by order_id.
2. Ensure business_date is Date, amounts are Whole Number (paise), and anomaly is Whole Number. Keep order_id as text. Rename the imported queries to reconciliation, quality, audit, daily_kpis.
3. Use reconciliation as the primary fact. No relationships are required for page 1; leave quality and audit disconnected for page 2 (run_id may appear multiple times in quality). For a more advanced model use a dedicated date dimension with one-to-many relationships to facts.
4. New measure on the reconciliation table:

```DAX
Order Keys = COUNTROWS(reconciliation)
Matched Orders = CALCULATE([Order Keys], reconciliation[status] = "MATCHED")
Exception Orders = CALCULATE([Order Keys], reconciliation[status] = "EXCEPTION")
Match Rate = DIVIDE([Matched Orders], [Order Keys])
Order Value INR = DIVIDE(SUM(reconciliation[order_paise]), 100)
Exposure INR = DIVIDE(SUM(reconciliation[exposure_paise]), 100)
Anomalies = SUM(reconciliation[anomaly])
```

5. New measures on quality:

```DAX
Input Rows = SUM(quality[total])
Accepted Rows = SUM(quality[accepted])
Rejected Rows = SUM(quality[rejected])
Weighted Quality = DIVIDE([Accepted Rows], [Input Rows])
```

6. Page 1: Financial Control. Top cards: Order Keys, Match Rate (percentage), Exposure INR (currency), Exception Orders. Line chart business_date vs Exposure INR. Stacked column business_date vs Order Keys, legend status. Table order_id, flags, priority, exposure_paise (or calculated column exposure_inr = reconciliation[exposure_paise]/100). Filter to EXCEPTION and sort descending exposure. Slicers business_date, priority, status. Anomaly card separate from exceptions.
7. Page 2: Pipeline & Quality. Cards Input Rows, Rejected Rows, Weighted Quality. Clustered bar source vs accepted/rejected. Table audit started/ended/status/files/accepted/rejected/error. Quality table path, completeness_pct, validity_pct, uniqueness_pct, quality_pct. Set these existing percent values to decimal number with percent indicated in field label, not percentage formatting (already 0–100).
8. Save locally as ReconIQ.pbix. After running a new batch, use Refresh; if files moved, update Power Query source paths. Do not publish synthetic records as real bank information.
9. Validate card counts against outputs/summary.json. Take your own screenshots for GitHub. The included HTML dashboard is a separate offline preview of the actual export, not a Power BI screenshot.
