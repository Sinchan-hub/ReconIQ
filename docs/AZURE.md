# Optional Azure deployment design (NOT deployed or tested)

Local pipeline is fully independent of Azure subscriptions. Microsoft service availability, limits and pricing can change; check your account before provisioning. Do not claim Azure experience until you finish the exercise.

## Suggested migration
- Azure Storage account with ADLS Gen2; containers landing, curated, rejected, control. Upload each immutable batch to landing/YYYY-MM-DD/*.csv. Keep truth labels outside input.
- ADF: create linked service to storage using managed identity with scoped role; test connection. Create parameterized dataset for landing path. Use Get Metadata (childItems), ForEach / Copy Data if moving file sources, then Databricks notebook activity. Pass batch date, landing/curated/control URIs. For development use manual trigger and inspect outputs; add daily trigger only when cost and access are understood.
- Databricks: create a small compatible Python 3.12 / Spark 4 runtime if available; if not, adapt/test versions explicitly. Install this project in the notebook environment (upload source or connect Git). The local Spark function currently creates/stops a local SparkSession and collects grouped results into driver memory; do NOT run it unchanged on a shared cluster. Adapt aggregate() to use the existing spark session and persist grouped aggregates to Delta, avoiding collect() for production-scale data.
- Replace SQLite manifest/transaction approach with durable Delta tables or an Azure SQL control database; use immutable object paths plus content hashes, transactional MERGE keys, and a batch audit record committed after success. Persist rejects and quality metrics. The local snapshot recomputes all ingested keys; for production, identify impacted keys and MERGE those only.
- Use Azure SQL or Synapse as serving layer if required; SQL Server publisher is an on-premises-style example and requires testing with Azure authentication and network access. Never embed a connection string in Git.
- Configure ADF retries, monitor runs, inspect activity error and failed batch, and document replay recovery. Set budget alerts and delete resources when finished.
- Validation checklist: ingest one batch, compare row counts and totals, ingest second batch, replay same path, verify unchanged totals, introduce invalid schema, verify failure/audit, confirm secrets are not exposed, capture screenshots and documentation.

No deployed ADF factory, Databricks workspace, Synapse pipeline, or cloud CI deployment is included. This is an implementation roadmap rather than evidence of cloud use.
