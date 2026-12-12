# Interview Prep — Microsoft Fabric (grounded in this project)

**Author:** Pravat Adhikari (GitHub: adhocpra)
**Positioning rule:** never claim production Fabric experience. The honest bridge: *"My production stack is ADF + Synapse at Kaiser Permanente and Databricks at Capital One. Fabric converges exactly those services, so I built this medallion lakehouse on Fabric end to end to prove the mapping — OneLake, Delta, Data Factory, Direct Lake."* Every answer below follows that pattern: Fabric concept → where it appears in this project → production analogue.

---

### 1. What is OneLake, and how is it different from ADLS Gen2?
OneLake is Fabric's single, tenant-wide SaaS data lake — every workspace gets OneLake storage automatically, organized by workspace/item rather than by storage account. ADLS Gen2 is a PaaS storage account you provision, secure, and manage per environment. In this project the lakehouse `Files/` and `Tables/` live in OneLake with zero storage provisioning; in my Kaiser production work the same medallion layout lives in ADLS Gen2 containers behind ADF. OneLake also adds shortcuts and a unified catalog, which ADLS alone doesn't provide.

### 2. Lakehouse vs Warehouse in Fabric — when do you pick which?
Both store Delta in OneLake and both expose T-SQL. A **Lakehouse** is Spark-first: Files + Delta tables, notebooks, and a read-only SQL analytics endpoint — best for data-engineering workloads, semi-structured data, and ML. A **Warehouse** is SQL-first: full T-SQL DDL/DML, multi-table transactions — best for SQL-centric BI teams migrating from Synapse dedicated pools. This project uses a Lakehouse because the transforms are PySpark medallion jobs (my Databricks/Synapse Spark background); the SQL analytics endpoint covers T-SQL DQ checks without a Warehouse.

### 3. What are OneLake shortcuts? Shortcut vs copy?
Shortcuts virtualize external data (ADLS Gen2, S3, other workspaces) into OneLake without moving bytes — reads hit the source. Copy (Data Factory) materializes data with ingest metadata. In this project I shortcut an ADLS landing container for zero-copy visibility, but the governed flow copies into bronze Delta so silver/gold are insulated from source changes and replayable — the same reason we land immutable bronze in ADLS in production. Shortcuts shine for cross-workspace sharing and reference data.

### 4. Explain Direct Lake. How is it different from Import and DirectQuery?
Direct Lake reads Delta/Parquet files in OneLake directly into the semantic model's VertiPaq engine on demand ("framing") — Import-like speed with no scheduled refresh copy, and new Delta versions are picked up automatically. DirectQuery sends live SQL to an endpoint per visual (flexible, slower, source-load). Import copies data on a schedule (fast, stale between refreshes). My gold star schema feeds a Direct Lake model here; over Synapse dedicated pools I used Import/DirectQuery — Direct Lake removes the refresh pipeline and the duplicated storage.

### 5. Data Factory in Fabric vs Azure Data Factory?
Same conceptual engine — pipelines, Copy activity, notebook activities, triggers/schedules — but SaaS-integrated: no integration runtime to manage for cloud sources, native Lakehouse/Warehouse connectors instead of linked-service/dataset sprawl, and workspace-based governance. This project's pipeline (Copy → three notebook activities with Succeeded dependencies) is a direct port of ADF patterns I run in production; the recreation guide maps each activity.

### 6. How does Delta Lake work in Fabric? What is V-Order?
Fabric tables are Delta (Parquet + transaction log) in OneLake, so you get ACID commits, time travel, schema enforcement/evolution, and MERGE — the same Delta semantics I use on Databricks. V-Order is a write-time Parquet optimization (sorting/encoding) that makes Direct Lake and Spark reads faster. My silver dedup (latest row per `claim_id`) and gold rebuilds rely on Delta overwrite/MERGE behaviour; production evolution is an incremental MERGE with a watermark.

### 7. Walk me through your medallion design in this project.
Bronze: CSVs land in `Files/bronze`, then append-only Delta tables with `_ingested_at`, `_source_file`, batch id — all strings, no business rules. Silver: type enforcement, dedup on business keys, referential checks against `silver_providers`, DQ gates (valid status, 0 ≤ paid ≤ billed) with failures quarantined to `silver_quarantine_claims` with named reasons. Gold: star schema (`gold_fact_claims`, `gold_dim_provider`, `gold_dim_date`) plus provider/diagnosis monthly aggregates for Direct Lake and SQL consumers. Same shape as my production pipelines; only the platform services changed.

### 8. How do you handle data quality?
Shift-left: validation gates in silver, upstream of gold and reports, so invalid records never reach a dashboard. Failures are quarantined with reasons, never silently dropped, and DQ assertions run as SQL checks (Spark SQL + T-SQL on the endpoint) after gold. The synthetic generator injects duplicates, invalid statuses, negative payments, and orphan providers so the gates demonstrably catch real failures — quarantine counts and reasons are part of the portfolio evidence.

### 9. Fabric capacity and licensing — how does pricing work?
Fabric runs on capacity (F-SKUs) measured in Capacity Units; workloads (Spark, SQL, Power BI) draw from the same CU pool with smoothing/bursting, instead of per-service meters like DWU + vCores + Power BI Premium separately. Trial capacity (F64-equivalent) powered this project. For production I'd size by concurrent Spark + BI load, monitor CU consumption in the capacity metrics app, and separate dev/test/prod workspaces (and possibly capacities) — the FinOps discipline carries over from Synapse/Databricks cost management.

### 10. What is a semantic model, and why star schema?
A semantic model is the governed BI layer over tables: relationships, DAX measures, hierarchies, formatting — one definition of "Denial Rate" for every report. Star schema (fact + dimensions, single-direction filters) is the layout Direct Lake and VertiPaq optimize for. Here: `gold_fact_claims` with `gold_dim_provider` and a marked `gold_dim_date` date table; measures like Denial Rate and Paid-to-Billed Ratio defined once in DAX.

### 11. How would you productionize this project?
Git integration for notebooks/pipelines with dev→test→prod deployment pipelines; incremental Delta MERGE instead of full gold rebuilds; parameterized pipelines with watermark tables; OneLake security + workspace roles per environment; capacity monitoring and alerting via Activator; DQ assertions as a gating pipeline activity that fails the run; and data contracts with source-system owners. Each step mirrors how my ADF/Databricks pipelines run in production today.

### 12. Spark in Fabric vs Databricks — differences?
Both run PySpark over Delta; the code here (DataFrame APIs, window dedup, joins) is portable. Fabric Spark is SaaS-managed (no cluster config; starter pools; `notebookutils` for lakehouse/filesystem operations, lakehouse mount at `/lakehouse/default`) and bills through capacity CUs. Databricks gives deeper control (Unity Catalog, cluster policies, Photon) and bills DBUs. At Capital One I work in Databricks; the transferable skill is the Spark/Delta engineering, which this project exercises on Fabric compute.

### 13. What are the SQL analytics endpoint's limits?
It's read-only T-SQL over Delta tables — great for BI tools and DQ assertions, but no DML/DDL on lakehouse tables (writes go through Spark or a Warehouse). I use it exactly that way here: the same DQ checks as Spark SQL, expressed in T-SQL for SQL-first consumers. If a team needed full T-SQL writes, I'd add a Fabric Warehouse fed from gold.

### 14. How does Fabric handle security and governance?
Entra ID identities throughout; workspace roles (Admin/Member/Contributor/Viewer) for item access; OneLake security for table/folder-level controls; connections hold credentials for external sources (e.g., the ADLS shortcut authenticates via an Entra-backed connection respecting ADLS ACLs); OneLake catalog for discovery. Sensitivity labels and Purview integration extend governance. My production analogue is ADF/Synapse RBAC + managed identities + Purview — same principles, SaaS surface.

### 15. Why Fabric for healthcare data engineering specifically?
Healthcare analytics is medallion-shaped: raw claims/encounter feeds, heavy DQ and referential rules, governed aggregates for reporting. Fabric collapses the ADF + Synapse + ADLS + Power BI estate many health systems already run into one SaaS platform with Delta everywhere and Direct Lake reporting — fewer moving parts for the same regulated-reporting stakes I work with at Kaiser. (Note: real PHI would require tenant/compliance review; this project uses synthetic data only.)

---

## Rapid-fire facts

- **Files vs Tables:** Files = raw landing (any format); Tables = Delta tables registered in the lakehouse metastore, queryable via Spark and the SQL endpoint.
- **notebookutils:** Fabric's utility library (filesystem `notebookutils.fs`, runtime context, secrets) — analogue of Databricks `dbutils`.
- **Default lakehouse mount:** `/lakehouse/default/Files` and `/lakehouse/default/Tables` in Spark.
- **Framing:** Direct Lake's process of loading Delta metadata/data into memory when a query arrives.
- **Fallback:** Direct Lake can fall back to DirectQuery if guardrails are exceeded — design gold to avoid it.
