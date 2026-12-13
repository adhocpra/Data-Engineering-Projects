# BigQuery + dbt Medallion Warehouse — Healthcare Claims

**Author:** Pravat Adhikari ([@adhocpra](https://github.com/adhocpra)) · Data Engineer

A medallion (raw → staging → marts) warehouse on **Google BigQuery**, modeled with **dbt-bigquery**, over a fully synthetic healthcare claims dataset (claims, encounters, providers — no real patient data). Built to demonstrate production-style BigQuery engineering: partitioned and clustered tables, incremental models, snapshot-based slowly-changing dimensions, dbt tests as data-quality gates, and cost guardrails for on-demand pricing.

> **Status: verified local run (DuckDB emulation, 2026-12-12); BigQuery cloud run pending sandbox sign-in.** The full medallion logic — generator, raw load, staging dedup/typing, star-schema marts, DQ gates + quarantine, incremental MERGE, Type-2 snapshot — has been executed end to end locally in DuckDB as an emulation of the BigQuery design (see [Verified local run](#verified-local-run-duckdb-emulation--not-a-bigquery-run) and [`local_emulation/RESULTS.md`](local_emulation/RESULTS.md)). **BigQuery itself has not been run yet**: the cloud run needs the account owner's Google sign-in to create the GCP sandbox project, which is the one blocked step. Exact next step: sign in at [console.cloud.google.com](https://console.cloud.google.com), create the project, then follow [RUNBOOK.md](RUNBOOK.md) §1–§7 (`gcloud auth login`, generate data, `scripts/01` + `scripts/02`, `dbt build`). No BigQuery live-run metrics are claimed until that run is done and its outputs are pasted back in.

## Architecture

```mermaid
flowchart LR
    subgraph GEN["Synthetic data (Python, stdlib)"]
        G[generate_data.py] --> C[claims.jsonl]
        G --> E[encounters.csv]
        G --> P[providers.csv]
    end
    subgraph BQ["BigQuery (US)"]
        subgraph RAW["raw dataset"]
            RC[raw_claims]
            RE[raw_encounters]
            RP[raw_providers]
        end
        subgraph STG["staging dataset (dbt views)"]
            SC[stg_claims<br/>dedup + typing]
            SE[stg_encounters]
            SP[stg_providers]
        end
        subgraph MART["marts dataset (star schema)"]
            FC[fct_claims<br/>incremental · partitioned<br/>by service_date · clustered<br/>by provider, payer]
            FD[fct_encounters_daily]
            DP[dim_provider]
            DPA[dim_payer]
            DD[dim_date]
        end
        SNAP[(snapshots.snap_providers<br/>Type-2 history)]
    end
    C -->|bq load| RC
    E -->|bq load| RE
    P -->|bq load| RP
    RC --> SC
    RE --> SE
    RP --> SP
    RP --> SNAP --> DP
    SC --> INT[int_claim_encounter<br/>ephemeral] --> FC
    SE --> INT
    SC --> DPA
    FC --> BI[BI / SQL analytics]
    FD --> BI
    SCHED[BigQuery scheduled queries<br/>daily rollup + DQ quarantine] -.-> FD
```

## What this project demonstrates

| Capability | Where |
|---|---|
| Synthetic data generation with planted DQ issues (duplicates, messy casing, paid > billed) | `generator/generate_data.py` |
| `bq` CLI loads (CSV + newline-delimited JSON), local-file and GCS variants | `scripts/02_load_raw.sh` |
| dbt sources with freshness checks | `dbt/models/staging/_sources.yml` |
| Staging dedup (`QUALIFY ROW_NUMBER()`), typing, normalisation | `dbt/models/staging/` |
| Ephemeral intermediate join layer | `dbt/models/intermediate/int_claim_encounter.sql` |
| Star schema: `fct_claims` + `dim_provider` / `dim_payer` / `dim_date` | `dbt/models/marts/` |
| Incremental model (MERGE on `claim_id`, 45-day reprocess window) | `dbt/models/marts/fct_claims.sql` |
| Partitioning (month on `service_date`) + clustering (`provider_id`, `payer`) | `fct_claims`, `fct_encounters_daily` |
| `require_partition_filter = true` so unfiltered scans fail fast | marts configs |
| Type-2 slowly-changing provider dimension | `dbt/snapshots/snap_providers.sql` |
| dbt tests: `unique`, `not_null`, `relationships`, `accepted_values` + 2 custom singular DQ tests | `dbt/models/*/_*.yml`, `dbt/tests/` |
| Cost guardrails: dry-run, bytes-billed caps, partition/cluster pruning, job audit | `sql/02_cost_guardrails.sql`, `dbt/profiles.yml.example` |
| Lightweight orchestration with BigQuery scheduled queries | `sql/05_scheduled_queries.sql`, RUNBOOK |
| Standalone DQ checks + example analytics | `sql/03_dq_checks.sql`, `sql/04_example_queries.sql` |

## Repository layout

```
bigquery-medallion-project/
├── README.md                  # this file
├── RUNBOOK.md                 # exact free-tier run steps
├── INTERVIEW-PREP.md          # BigQuery/GCP Q&A grounded in this project
├── RESUME-EVIDENCE.md         # truthful, project-scoped resume language
├── generator/
│   └── generate_data.py       # synthetic claims/encounters/providers
├── local_emulation/
│   ├── run_local_duckdb.py    # DuckDB emulation of the BigQuery design
│   └── RESULTS.md             # verified local-run evidence (not BigQuery)
├── scripts/
│   ├── 01_create_datasets.sh  # bq mk: raw / staging / marts / snapshots
│   └── 02_load_raw.sh         # bq load: CSV + JSONL into raw
├── sql/
│   ├── 01_create_datasets.sql
│   ├── 02_cost_guardrails.sql
│   ├── 03_dq_checks.sql
│   ├── 04_example_queries.sql
│   └── 05_scheduled_queries.sql
└── dbt/
    ├── dbt_project.yml
    ├── profiles.yml.example   # oauth + maximum_bytes_billed guardrail
    ├── models/
    │   ├── staging/           # sources, stg_* views, tests
    │   ├── intermediate/      # ephemeral enrichment
    │   └── marts/             # dims + incremental fct_claims
    ├── snapshots/             # snap_providers (Type 2)
    ├── tests/                 # custom singular DQ tests
    └── macros/                # schema-name override (exact layer names)
```

## Quickstart

Full detail (GCP project setup, auth, expected outputs, cost safety, teardown) is in **[RUNBOOK.md](RUNBOOK.md)**. The short version:

```bash
python3 generator/generate_data.py
export GCP_PROJECT=your-sandbox-project
bash scripts/01_create_datasets.sh
bash scripts/02_load_raw.sh data
cd dbt && dbt build        # snapshot + models + tests, in dependency order
```

## Design decisions worth reading

- **Dedup at staging, not at load.** Raw keeps every delivery (including re-sent claim rows); `stg_claims` keeps the latest `ingested_at` per `claim_id`. Raw stays a faithful landing zone; correctness is enforced where it can be tested.
- **Partition by `service_date` (month), cluster by `provider_id`, `payer`.** Almost every claims query filters on date first, then provider or payer — partitioning prunes whole months, clustering prunes blocks inside them.
- **`require_partition_filter` on the facts.** On-demand BigQuery bills by bytes scanned, so an accidental unfiltered dashboard query is a cost bug. The table itself rejects it.
- **Incremental MERGE with a 45-day window.** Re-runs merge only recent service dates; anything older needs an explicit `--full-refresh`. The trade-off (late data older than 45 days) is documented, not hidden.
- **One custom DQ test is *expected to fail*.** The generator plants 5 claims where paid > billed. `assert_paid_not_exceeds_billed` catching exactly those 5 is the proof the gate works — see RUNBOOK "Expected test results".
- **Scheduled queries before Composer.** Two daily jobs (rollup refresh + DQ quarantine) run natively in BigQuery with zero infrastructure. Cloud Composer (Airflow) or Dataform earn their place when dependencies, retries, and multi-system orchestration outgrow two SQL statements — notes in the RUNBOOK.

## Redshift / Databricks → BigQuery bridge

My production experience is on Amazon Redshift and Databricks (Delta Lake) with dbt; this project maps those concepts onto BigQuery. This table is the translation I use in design discussions — same warehouse engineering, different physical levers.

| Concept | Redshift (production experience) | Databricks / Delta (production experience) | BigQuery (this project) |
|---|---|---|---|
| Physical row grouping for joins/filters | Distribution key (`DISTKEY`) co-locates join rows on nodes | Liquid clustering / `ZORDER` on Delta files | **Clustering** (`cluster_by`) co-locates rows in blocks; no node management |
| Sort / scan pruning | Sort key (`SORTKEY`) + zone maps skip blocks | Partition columns + data skipping on file stats | **Partitioning** (date/integer/range) prunes partitions; clustering prunes blocks within them |
| Maintenance | `VACUUM` / `ANALYZE` run by the engineer | `OPTIMIZE` / `VACUUM` on Delta tables | Automatic: storage optimisation and statistics are managed by Google |
| Storage format | Proprietary columnar, node-local | Delta (Parquet + transaction log) on object storage | Native columnar storage (Capacitor), fully managed; storage decoupled from compute |
| Scaling compute | Resize cluster / RA3 managed storage; WLM queues | Serverless / job clusters, Photon | Slots: on-demand (per-TB scanned) or editions/reservations; autoscaling is invisible |
| Cost model | Pay for cluster hours whether queries run or not | Pay for DBU-hours while clusters run | **Pay per byte scanned** (on-demand) — query shape *is* the cost lever |
| Cost guardrail | WLM query monitoring rules | Cluster policies, job timeouts | `maximum_bytes_billed`, dry-run estimates, `require_partition_filter` |
| Incremental loads | `MERGE` / delete+insert with staging tables | Delta `MERGE INTO`, Change Data Feed | dbt incremental `merge` strategy; native `MERGE` DML |
| Slowly-changing dims | Hand-built Type-2 merges | Delta merge + history | dbt **snapshots** (timestamp strategy) → Type-2 table |
| External data | Redshift Spectrum over S3 | External tables / Unity Catalog volumes | External tables over GCS, BigLake; load jobs are free |
| Orchestration | Airflow / Step Functions | Workflows (Jobs), Airflow | Scheduled queries → Dataform → Cloud Composer (managed Airflow) |
| Time travel | Snapshots (cluster-level) | Delta time travel (`VERSION AS OF`) | Table time travel up to 7 days (`FOR SYSTEM_TIME AS OF`) |
| Governance | IAM + schema/table grants, Lake Formation | Unity Catalog grants | IAM at project/dataset/table level, column-level security via policy tags |

## Data model

- **Grain:** one row per claim in `fct_claims`; one row per encounter-day-type in `fct_encounters_daily`.
- **Dimensions:** provider (Type 2 via snapshot), payer (Government/Commercial segment), calendar date.
- **Keys:** natural keys retained alongside `FARM_FINGERPRINT` surrogate keys on the fact.
- **Measures:** billed, paid, write-off, paid ratio, days-to-submit, denial flag.

## Verified local run (DuckDB emulation — not a BigQuery run)

Run 2026-12-12 with `local_emulation/run_local_duckdb.py` (DuckDB, generator seed 42). This is a **local DuckDB emulation of the BigQuery design — BigQuery cloud run pending sandbox sign-in**. Each dbt-bigquery model was translated to DuckDB SQL (translation table in the script header); `require_partition_filter` has no DuckDB equivalent and was not emulated. Full evidence: [`local_emulation/RESULTS.md`](local_emulation/RESULTS.md).

| Check | Result |
|---|---|
| Raw load | 200 providers · 5,000 encounters · 8,177 claims (incl. planted duplicates + 5 DQ violations) |
| Staging dedup | 172 re-delivered claim rows removed → 8,005 claims; 100 messy payer rows normalised to 8 distinct payers |
| Marts | `fct_claims` 8,005 · `fct_encounters_daily` 2,739 · `dim_provider` 200 · `dim_payer` 8 · `dim_date` 731 |
| DQ gates | 0 failures on duplicates, orphans, future/submitted-before-service dates, null keys, dimension relationships, accepted values; **exactly 5 paid > billed** (the planted violations) → copied to `dq_quarantine` |
| Reconciliation | Billed $20,244,378.89 and paid $11,332,612.40 tie exactly across staging, `fct_claims`, and the daily rollup |
| Partition/cluster analogue | Parquet export partitioned by service month (24 partitions), sorted by provider/payer within partition; read-back 8,005 rows, single month (2025-12) 333 rows |
| Incremental MERGE (45-day window) | Batch of 65 (50 new + 10 in-window updates + 5 out-of-window updates): 8,005 → 8,055 rows, paid $11,332,612.40 → $11,374,641.19; out-of-window updates skipped as designed; re-running the same MERGE was a no-op (idempotent) |
| Type-2 snapshot | Provider P00001 specialty change closed the old row and opened a new current row: `dim_provider` 200 → 201 rows, 200 current |

What this proves: the pipeline logic executes and ties out. What it does not prove: anything about BigQuery itself (`bq load`, dbt-bigquery adapter, partition pruning, bytes billed, scheduled queries). That requires the sandbox run.

**BigQuery-blocked note — exact next step for the account owner:** the cloud run is blocked only on Google sign-in (no credentials were available to the local run, and no account creation was attempted). To unblock: (1) sign in at [console.cloud.google.com](https://console.cloud.google.com) and create a project (e.g. `pravat-bq-medallion`), enabling the BigQuery API — RUNBOOK §1; (2) locally run `gcloud auth login` + `gcloud auth application-default login` — §3; (3) `python3 generator/generate_data.py`, `bash scripts/01_create_datasets.sh`, `bash scripts/02_load_raw.sh data` — §4–§5; (4) configure dbt from `dbt/profiles.yml.example` and run `dbt build` — §6–§7. Expected cloud results should match the local numbers above (8,177 raw claims, 5 failing paid>billed rows); then paste the real BigQuery outputs here and update the status line.

## Honest scope

- All data is synthetic and generated locally; nothing here touches real healthcare data.
- BigQuery/GCP depth in this repo is project-based. My production warehouse experience is Redshift and Databricks with dbt (Capital One) and healthcare data engineering at Kaiser Permanente — the mapping table above is how those skills transfer, and [RESUME-EVIDENCE.md](RESUME-EVIDENCE.md) keeps the language precise.
- No BigQuery performance or cost numbers are claimed until the RUNBOOK has been executed on a live sandbox and its outputs recorded. The only run numbers in this repo are the DuckDB emulation results above, labelled as such.

## License

MIT — synthetic data and code are free to reuse for learning.
