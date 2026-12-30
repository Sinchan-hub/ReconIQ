# ReconIQ
### Automated financial reconciliation & data quality pipeline

A local-first, reproducible data engineering portfolio project for a simplified order-to-cash workflow. All financial records are **synthetic**, generated with seed 42; this is not an actual bank system or a production deployment.

## Start here (Windows + Anaconda, no Docker)
1. Extract this ZIP to a short folder such as C:\Projects\ReconIQ. Open **Anaconda Prompt**, not PowerShell.
2. Navigate to the extracted project folder (the one containing README.md):
   ```bat
   cd /d C:\Projects\ReconIQ
   conda create -n reconiq python=3.12 -y
   conda activate reconiq
   conda install -c conda-forge openjdk=17 -y
   python -m pip install -r requirements.txt
   python --version
   java -version
   where python
   set PYSPARK_PYTHON=%CONDA_PREFIX%\python.exe
   set PYSPARK_DRIVER_PYTHON=%CONDA_PREFIX%\python.exe
   set SPARK_LOCAL_IP=127.0.0.1
   ```
   If Java is not found, install a Java 17 JDK and set JAVA_HOME to its installation root, then reopen the prompt. Java 17/21 are the intended runtime options. If the conda install fails, use a locally installed Java 17 JDK. A native Hadoop warning can appear in local Spark; only troubleshoot if the actual job fails. These Windows commands are provided for reproduction but were not run on Windows in the creation environment.

3. Five generated batches (50,000 order records plus linked payments/settlements) are included under data/incoming. To reproduce into a fresh directory:
   ```bat
   python -m reconiq.generate --root demo_input --orders 50000 --days 5 --seed 42
   ```
   Keep each input batch immutable. Do not regenerate different data over files already processed by a database.
4. Run tests:
   ```bat
   python -m pytest -q
   ```
5. Demonstrate first 3 days, then the remaining files, then replay. Use a new database separate from the included evidence outputs:
   ```bat
   python -m reconiq.pipeline --root data/incoming --db state/demo.db --out demo_outputs --engine spark --through 2026-01-03
   python -m reconiq.pipeline --root data/incoming --db state/demo.db --out demo_outputs --engine spark
   python -m reconiq.pipeline --root data/incoming --db state/demo.db --out demo_outputs --engine spark
   python -m reconiq.evaluate --root data/incoming --out demo_outputs
   python -m reconiq.dashboard --out demo_outputs
   start demo_outputs\dashboard.html
   ```
   The final replay must load zero new files. Audit records deliberately track each run even when financial results do not change. To start fresh, use another database path such as state/demo2.db. The bundled outputs are a separate evidence snapshot; your run gets its own run IDs/timestamps.
6. If Spark is temporarily unavailable, use `--engine python` for the equivalent aggregation logic. This fallback is not evidence of PySpark; test the Spark path before listing PySpark on your resume.
7. Follow docs/POWER_BI.md to create a two-page Power BI report. No PBIX or Windows execution is claimed. Open outputs/dashboard.html for the offline preview. Load the generated CSVs into Power BI.
8. (Optional) Follow SQL Server and Azure sections below; SQLite is the working core.

## Architecture

```
orders.csv | payments.csv | settlements.csv  (immutable daily files)
                    |
       Python schema + field validation
                    |----> rejected rows + quality metrics
       SQLite accepted ledger + SHA-256 manifest
                    |
       PySpark groupBy(order_id, source)
         SUM(amount), COUNT, payment IDs
                    |
       Python three-way matching + robust z-score
                    |
       SQLite atomic reconciliation snapshot + run audit
                    |
     CSVs / HTML preview / Power BI / SQL Server publisher
```

## What the project actually implements
- Validates file schemas and row fields; invalid records go to a quarantine CSV. Source ID uniqueness is checked against the accepted ledger.
- Reads new immutable files only, with SHA-256 tracking to stop changed files from silently replacing history. Entire batch transaction rolls back on failure.
- Uses integer paise; groups by order key/source BEFORE comparing ledgers, preventing many-to-many multiplication. Grouping uses PySpark when selected.
- Compares three ledgers for missing rows, repeated order/payment/settlement rows, amounts and settlement-to-payment identity. Supports late arrivals in new files, not replacement/correction transactions.
- Exposure = largest ledger total − smallest ledger total per order key, with absent ledger treated as zero; a proxy for investigation, not actual loss. Flags can overlap; link discrepancies may have zero exposure.
- Prioritizes duplicate/missing-order cases or exposure >= ₹5,000 as HIGH. Other exceptions are MEDIUM.
- Modified z-score on single-order amounts using median and median absolute deviation (MAD), flag >3.5. Generator includes occasional high-value cases; high-value does not prove fraud.
- Input ingestion is incremental. Reconciliation recomputes the complete accepted snapshot for new batches; not a distributed end-to-end incremental engine.
- Azure/ADF/Databricks deployment guidance and SQL Server serving-layer code are present but not run in this environment.

## File guide
| Location | Purpose |
|---|---|
| reconiq/generate.py | Seeded dataset and independent scenario labels |
| reconiq/core.py | Field checks, Spark/Python group aggregation, matching and scoring |
| reconiq/pipeline.py | Transactional file ingestion, manifest, rejects, control tables, exports |
| reconiq/evaluate.py | Evaluate generated scenario labels, never used for matching |
| reconiq/dashboard.py | Generate offline HTML dashboard from exports |
| reconiq/sqlserver.py | Optional SQL Server transactional snapshot publisher |
| sql/sqlserver.sql | SQL Server table DDL, index, daily view, exception stored procedure |
| sql/analysis.sql | SQL CTE, windows, ranking, source-total checks |
| tests/test_core.py | Functional tests including Spark parity |
| .github/workflows/ci.yml | GitHub Actions CI definition; execution on GitHub not verified |
| data/incoming/ | 5 batches of synthetic inputs and independent ground_truth.csv |
| outputs/ | Actual run exports and dashboard preview |
| evidence/ | Actual test and run logs |
| docs/ | Power BI, Azure, interview and resume guidance |

## Data contracts
Each source has row_id (unique per source), order_id (business join key), business_date (ISO date), amount_paise (positive integer), plus channel for orders or payment_id for other sources. One business transaction should have one row in each ledger; legitimate splits, fees, refunds, currency conversion, settlement delays / SLA windows, reversals, chargebacks, and fallback fuzzy matching are outside this contract. Date represents business transaction date, not a timestamp. Different dispositions are injected with fixed probabilities by the generator; no real payment card numbers or personal data are included.

Output data dictionaries:
- reconciliation.csv: one row per union of accepted order IDs, amounts and counts by source; status, pipe-separated flags, priority, exposure in paise, robust_z and anomaly.
- daily_kpis.csv: one row per earliest observed business date for each order key; sums and matched counts.
- quality.csv: per processed source file input/accepted/rejected counts, completeness, validity, uniqueness against accepted row IDs, quality=accepted/total percentages. The checks overlap. A bad row may affect several metrics.
- rejected.csv: source path, CSV line, reason, synthetic payload, run ID.
- audit.csv: one row per execution, UTC start/end timestamps, status, newly committed files and accepted/rejected counts; failed run counts are zero because the transaction rolls back.
- manifest.csv: committed paths, SHA-256, originating run ID.
- evaluation.json: precision and recall on labelled synthetic injected exceptions; scenario hit rate counts the intended flag. Invalid settlement rows are quarantined and then detected as missing settlements.
- summary.json: order key count, matched/exception count, match rate, exposure, anomaly count, accepted and rejected source rows.

## SQL Server Express extension (Windows)
This is a functioning publisher design but SQL Server itself was not available for verification. Install SQL Server Express (Database Engine), SQL Server Management Studio and Microsoft ODBC Driver 18 for SQL Server if not already installed. Use Windows authentication. In SSMS connect to local instance (often .\\SQLEXPRESS), then run:
```sql
CREATE DATABASE ReconIQ;
GO
```
From the activated Anaconda Prompt:
```bat
python -m pip install -r requirements-sqlserver.txt
set RECONIQ_SQL_CONNECTION=DRIVER={ODBC Driver 18 for SQL Server};SERVER=.\SQLEXPRESS;DATABASE=ReconIQ;Trusted_Connection=yes;Encrypt=yes;TrustServerCertificate=yes
python -m reconiq.sqlserver --db state/demo.db
```
TrustServerCertificate=yes is a local development convenience for self-signed certificates; use trusted certificates for production. Adjust SERVER to your instance. Never commit credentials or use personal transaction data. Publisher reads a consistent SQLite snapshot, transactionally refreshes the SQL Server tables, and checks row counts before commit. It is not incremental SQL Server ingestion; the SQLite state is authoritative. A repeated publish replaces the serving snapshot. In SSMS select database ReconIQ and run sql/analysis.sql, compare source totals to output summary. Use the stored procedure with date parameters to retrieve prioritized exceptions. Power BI can import from SQL Server instead of CSV after validating the connection.

## GitHub / CI
Create a personal repo, initialize git inside ReconIQ, commit the project and push to your own repo. In Actions check workflow 'ReconIQ tests', and download the evidence artifact if it passes. Actual local test evidence is included; the GitHub-hosted workflow has not been run here. CI validates code, not a deployment to Azure.
```bat
git init
git add .
git commit -m "Build reproducible reconciliation pipeline"
git branch -M main
git remote add origin https://github.com/YOUR_USERNAME/ReconIQ.git
git push -u origin main
```
Use real follow-up commits when you improve code, create your Power BI output, and fix issues. Do not invent a commit history.

## Suggested learning path
Day 1: generate 20 orders and inspect every CSV. Day 2: trace validate(), aggregate() and reconcile() in code; hand calculate three orders. Day 3: run incremental/replay and schema failure tests. Day 4: implement SQL Server publishing and run SQL queries. Day 5: build Power BI pages, explain metrics. Day 6: push to GitHub, verify CI, do a screen recording, then update resume. Azure is optional after that.

## Known limits
SQLite single writer; local driver collects source aggregates; data is small enough for a laptop, not a production scale proof. Validation is in Python, only aggregation is Spark. No fuzzy matching, real account access, automated remediation, cloud credentials or live integration. File-level SHA-256 protects against accidental overwrite but is not cryptographic authentication. CSV export occurs after commit and can be regenerated on replay; not an atomic multi-file publish. Logs contain synthetic raw payloads, so real deployments must mask and restrict them. Statistical scores are descriptive, not ML fraud estimates. No guarantee of shortlisting.

## Actual bundled test evidence
The included sample run used Python 3.12.16, Spark 4.0.1 and Java 21 on Linux. 149,367 input rows across 15 source files; 149,077 accepted, 290 quarantined. 50,000 order keys, 46,140 matched, 3,860 exceptions (92.28% match rate), 93 amount anomalies; exposure indicator ₹14,717,232.00. All three accepted source totals match the reconciliation totals (difference 0 paise). Replay loads zero files. The synthetic scenario evaluator returned 3,860 true positives, 46,140 true negatives, zero false positives/negatives; perfect synthetic performance is expected for rules aligned with generated cases, not real world model accuracy. See evidence/integrity.txt and evidence/pytest.txt. Spark logs include non-fatal native Hadoop/large task warnings; no production-scale claim.

You may also run sql/sqlite_analysis.sql using a SQLite database viewer against state/demo.db. The SQL Server variant is in sql/analysis.sql.
