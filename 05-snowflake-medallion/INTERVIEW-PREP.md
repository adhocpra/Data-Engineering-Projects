# Snowflake Interview Prep — Healthcare Claims Project

Fifteen likely questions for a Data Engineer role, answered from this project plus production Databricks/Redshift experience. The honest framing throughout: *"My production depth is Databricks and Redshift; I built this Snowflake project end-to-end to port the same medallion patterns, so I can speak to Snowflake's model from hands-on work and map it to what I run in production."* Never claim production Snowflake experience.

---

**1. How does Snowflake's architecture differ from a traditional warehouse / from Databricks?**
Snowflake separates storage, compute, and cloud services. Data lives once in cloud object storage in Snowflake's columnar micro-partition format; virtual warehouses are independent compute clusters that read that shared storage, so ETL and BI workloads don't contend. The cloud-services layer handles metadata, optimization, and transactions. Compared with Databricks, where compute attaches to Delta tables on my own storage, Snowflake manages the storage format and metadata for me — I trade some low-level control (no custom file layout) for zero infrastructure management. In this project I ran one X-Small warehouse; in production I'd split ingest, transform, and BI warehouses the same way I split Databricks job clusters from SQL warehouses.

**2. What is a virtual warehouse, and how do you size and cost-control one?**
A virtual warehouse is an independent MPP compute cluster; size (X-Small to 6X-Large) doubles nodes and credit burn per step. Cost control levers: right-size (start X-Small, scale on evidence), `AUTO_SUSPEND` aggressively (I used 60 seconds), `AUTO_RESUME` for convenience, multi-cluster warehouses for concurrency spikes instead of oversizing, and resource monitors with credit quotas and suspend triggers. My project warehouse has a 50-credit monthly monitor that notifies at 75% and suspends at 90% — the same discipline as cluster policies and job-cluster sizing I use on Databricks, expressed declaratively.

**3. Explain micro-partitions and clustering. When do you add a clustering key?**
Snowflake stores tables in immutable micro-partitions of ~50–500 MB compressed, each with min/max metadata per column. Queries prune partitions whose ranges can't match the filter — that's the main performance mechanism, similar in spirit to Delta's data skipping/Z-ordering. Natural ingestion order often clusters well enough; I add an explicit clustering key when a large table is repeatedly filtered on a column with poor natural locality. In this project `fct_claims` is clustered by service month because every reporting query filters by month. Clustering costs credits to maintain, so I wouldn't cluster small tables or rarely filtered columns.

**4. COPY INTO vs Snowpipe — when do you use each?**
`COPY INTO` is a bulk load I trigger: best for scheduled batches, backfills, and when I want explicit control; it tracks loaded files for 64 days, which makes re-runs idempotent. Snowpipe is continuous, serverless ingestion: files landing in a stage load within about a minute, billed per file rather than warehouse time — the counterpart of Databricks Auto Loader. I'd use Snowpipe for near-real-time file arrival (e.g., clearinghouse drops throughout the day) and `COPY INTO` for controlled batch windows. This project uses internal-stage `COPY INTO` so it runs without cloud credentials; the Snowpipe production pattern (S3 + storage integration + auto-ingest) is documented in `sql/09_snowpipe_optional.sql`.

**5. How do streams and tasks work together for incremental loads?**
A stream is a CDC object on a table: it records inserts/updates/deletes since its offset, with `METADATA$ACTION` and row IDs. A task is Snowflake's scheduler; combined with `WHEN SYSTEM$STREAM_HAS_DATA(...)`, it only runs when there's something to process. My pattern: stream on `RAW_CLAIMS`, a 5-minute task that `MERGE`s new rows into the staging table, deduplicating with `QUALIFY ROW_NUMBER()`. Reading a stream inside DML advances its offset, so consumption is exactly-once per successful transaction. It's the native equivalent of the Auto Loader + `MERGE INTO` pattern I use with Delta, minus the external orchestrator.

**6. What is a dynamic table, and how does it compare to dbt models or tasks?**
A dynamic table is a declarative, continuously refreshed materialization: I define the query and a target lag, and Snowflake incrementally maintains the result. Compared with dbt (batch, explicit runs, tests and lineage) it's less code but also less control — no test framework, refresh logic is Snowflake's. Compared with stream+task+MERGE it's far less boilerplate for derived aggregates. In this project I built the monthly aggregate both ways (`agg_claims_monthly` via dbt, `DT_CLAIMS_MONTHLY` as a dynamic table) so I can articulate the trade-off: dbt for governed, tested models; dynamic tables for simple, freshness-sensitive derivations.

**7. Explain zero-copy cloning. What does it cost?**
Cloning creates a new table/schema/database that shares the source's micro-partitions via metadata pointers — instant, and zero additional storage until rows in either copy change, at which point only the changed partitions diverge (copy-on-write). It's ideal for dev/test environments and pre-release snapshots. I cloned the staging table and the whole curated schema in this project; storage metrics confirm the clone adds ~0 bytes initially. Delta's shallow clone is the closest Databricks analog, but Snowflake clones are fully independent objects with their own grants and Time Travel.

**8. Time Travel vs Fail-safe — what's the difference?**
Time Travel lets me query or restore data as of a past timestamp/offset within the retention window (1 day on Standard, up to 90 days on Enterprise) and `UNDROP` dropped objects. Fail-safe is a separate 7-day, Snowflake-only recovery period after Time Travel expires, for disaster recovery via support — not something I can query directly. I demoed Time Travel by simulating a bad bulk update on a dev clone and restoring the pre-update state with `AT (OFFSET => -300)`. Both features cost storage (retained partitions), so retention is a deliberate trade-off, like Delta's vacuum retention settings.

**9. How does RBAC work in Snowflake? How did you structure roles here?**
Access is role-based and hierarchical: privileges are granted to roles, roles to users and to other roles; every object has an owning role. Best practice is least-privilege custom roles rather than working as SYSADMIN/ACCOUNTADMIN. Here `DEVELOPER_ROLE` owns the database/schemas and builds pipelines; `ANALYST_ROLE` gets `USAGE` plus `SELECT` on curated tables/views including future grants, so new gold tables are automatically readable. Ownership transfer with `COPY CURRENT GRANTS` keeps existing access intact. It maps closely to Unity Catalog's grant model, with Snowflake's future-grants feature being a neat touch for new objects.

**10. How do you handle semi-structured JSON in Snowflake?**
Load it into a `VARIANT` column and query it natively: colon-path access (`event_data:payload:channel::STRING`), `FLATTEN` for arrays, and casts at the boundary. In this project 2,000 claim lifecycle events land as JSON → VARIANT, then a dbt staging model flattens them into typed columns. For query performance on heavily used paths I'd materialize extracted columns (as the staging model does) rather than scanning VARIANT repeatedly. This is smoother than the `from_json` + schema-string dance in Spark, though I still enforce a schema contract in the silver layer either way.

**11. How do you run dbt on Snowflake, and what does your testing strategy look like?**
dbt connects via `dbt-snowflake` with a profile pointing at a dedicated warehouse and role. Sources declare the RAW tables with freshness checks on `_loaded_at`; staging models type and dedupe; curated models build the star schema with clustering declared via `cluster_by` config. Tests: `unique`/`not_null` on keys, `relationships` for FK integrity, `accepted_values` for status domains — plus SQL boundary checks before dbt ever runs, because I validate shift-left: invalid records are flagged and quarantined in silver, never silently dropped. That's the same pattern as my production Databricks work — validation gates upstream so invalid records never reach a report.

**12. A query is slow. How do you debug performance in Snowflake?**
Start with the query profile: look at partitions scanned vs. total (pruning effectiveness), bytes spilled to local/remote storage (warehouse too small or a bad join), and the most expensive operator. Common fixes: add/adjust a clustering key for the dominant filter, avoid functions on filter columns that defeat pruning, right-size the warehouse for spilling, rewrite skewed joins, and use result caching awareness (24-hour result cache can mask real cost). I'd also check `QUERY_HISTORY` for queueing — if queries queue, it's concurrency (multi-cluster), not size. Same diagnostic order I use on Databricks SQL warehouses, with micro-partition pruning in place of file skipping.

**13. How do you control Snowflake costs day to day?**
Four levers: (1) warehouse hygiene — smallest size that meets SLA, aggressive auto-suspend, separate warehouses per workload so BI doesn't pay for ETL-sized compute; (2) resource monitors with quotas and suspend triggers per warehouse/account; (3) storage discipline — Time Travel retention set deliberately, transient tables for staging where recovery isn't needed, clones instead of copies; (4) query efficiency — clustering and pruning so less data is scanned. I monitor with `WAREHOUSE_METERING_HISTORY` and `TABLE_STORAGE_METRICS` in ACCOUNT_USAGE. My project ran the full pipeline on an X-Small warehouse with a 50-credit cap; the full run used only a few credits.

**14. What is Snowflake data sharing, and when would you use it?**
Secure data sharing lets me grant another Snowflake account read access to live objects (tables, views, UDFs) without copying data — the consumer queries my storage with their compute. Use cases: sharing curated data with partners/vendors, cross-account dev/prod patterns, and the Marketplace for external datasets. Governance-wise I'd share curated views, never raw tables, and use row-access policies/masking where needed. I haven't needed it in this project (single account), but it's the clean answer to "how do we give the analytics vendor claims data without ETL-ing extracts" — much better than file drops.

**15. You have deep Databricks experience but this role is Snowflake. Why should we hire you?**
Because the engineering transfers and I've proven the translation. My production work is medallion pipelines on Databricks/Delta with Unity Catalog governance, dbt, and shift-left data-quality gates in healthcare and finance. For Snowflake I built this project end-to-end — stages, `COPY INTO`, streams/tasks, dynamic tables, dbt models and tests, RBAC, resource monitors, cloning and Time Travel — porting each Databricks pattern to its Snowflake counterpart (the README has the mapping table). Concepts like CDC merges, clustering/pruning, semi-structured handling, and cost governance are the same discipline in both platforms; the syntax and service names differ, and I've now worked in both. I'd be productive in week one and honest about what's project experience versus production.

---

### Rapid-fire facts to have ready

- Warehouse sizes double credits per step (X-Small = 1 credit/hour); billing is per-second with a 60-second minimum per resume.
- Micro-partitions: 50–500 MB compressed, immutable, columnar; pruning via min/max metadata.
- Result cache: 24 hours, invalidated when underlying data changes.
- `COPY INTO` load history: 64 days; `FORCE = TRUE` overrides (and duplicates).
- Streams: standard (all DML), append-only, insert-only (external tables). Consuming a stream in DML advances the offset transactionally.
- Tasks: serverless or warehouse-backed; DAGs via predecessor tasks; `SYSTEM$STREAM_HAS_DATA` for conditional runs.
- Time Travel retention: 0–1 day Standard, up to 90 days Enterprise; Fail-safe adds 7 days (support-only).
- Editions: Standard → Enterprise (multi-cluster, 90-day Time Travel, materialized views) → Business Critical (HIPAA, PrivateLink) → VPS.
- Semi-structured types: `VARIANT`, `OBJECT`, `ARRAY`; `FLATTEN` for arrays; path access with `:` and `[]`.
- Secure views + row access policies + dynamic data masking = column/row-level governance toolkit.
