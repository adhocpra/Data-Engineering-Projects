# BigQuery + dbt Medallion Warehouse — Healthcare Claims

**Author:** Pravat Adhikari ([@adhocpra](https://github.com/adhocpra)) · Data Engineer

A medallion (raw → staging → marts) warehouse on **Google BigQuery**, modeled with **dbt-bigquery**, over a fully synthetic healthcare claims dataset (claims, encounters, providers — no real patient data). Built to demonstrate production-style BigQuery engineering: partitioned and clustered tables, incremental models, snapshot-based slowly-changing dimensions, dbt tests as data-quality gates, and cost guardrails for on-demand pricing.

> **Status: code-complete; runbook-verified.** The generator, dbt project, load scripts, and SQL in this repo are complete and validated locally (Python compiles; dbt YAML parses). The end-to-end run executes on a GCP free-tier sandbox by following [RUNBOOK.md](RUNBOOK.md) — no live-run metrics are claimed here until that run is done and its outputs are pasted back in.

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

## Honest scope

- All data is synthetic and generated locally; nothing here touches real healthcare data.
- BigQuery/GCP depth in this repo is project-based. My production warehouse experience is Redshift and Databricks with dbt (Capital One) and healthcare data engineering at Kaiser Permanente — the mapping table above is how those skills transfer, and [RESUME-EVIDENCE.md](RESUME-EVIDENCE.md) keeps the language precise.
- No performance or cost numbers are claimed until the RUNBOOK has been executed on a live sandbox and its outputs recorded.

## License

MIT — synthetic data and code are free to reuse for learning.
