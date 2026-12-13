# RESUME-EVIDENCE — truthful language for this project

**Purpose:** exact, defensible wording for resumes, portfolio pages, and application forms. Every claim below is project-scoped. Nothing here asserts production GCP/BigQuery experience — production warehouse experience is Redshift/Databricks + dbt at Capital One, healthcare data engineering at Kaiser Permanente.

**Timing rule:** use the "once run" wording only after the RUNBOOK has been executed on a live GCP sandbox. Until then, use the "built" wording (code-complete; runbook-verified). Do not add run metrics (rows processed, bytes scanned, test pass counts) that were not actually observed.

**Interim state (2026-12-12):** the medallion logic has been executed end to end as a **local DuckDB emulation** (`local_emulation/RESULTS.md`: 8,177 raw claims → 8,005 after dedup, 5 planted DQ violations quarantined, incremental MERGE + Type-2 snapshot verified). That is *not* a BigQuery run — the cloud run is blocked on the account owner's Google sandbox sign-in. Truthful interim skills line: **"BigQuery (project-based design: partitioned/clustered star schema, incremental MERGE, dbt tests — logic verified in a local DuckDB emulation; GCP sandbox run pending)"**. Recommendation: hold any bare "BigQuery" skills-list claim until the sandbox run lands; with the qualifier above (and the project entry visible), the design claim is defensible today.

---

## Project entry (resume Projects section — only if a Projects section is used)

**BigQuery + dbt Medallion Warehouse — Healthcare Claims (portfolio project)**
*BigQuery · dbt-bigquery · Python · SQL*

Once run (post-RUNBOOK):

- Built a medallion warehouse on BigQuery (raw → staging → marts) over synthetic healthcare claims data (~13,000 rows across claims, encounters, providers), loading CSV/JSONL extracts with the `bq` CLI and modeling with dbt.
- Designed a star schema (`fct_claims`, provider/payer/date dimensions) with monthly partitioning on service date, clustering by provider and payer, and `require_partition_filter` to enforce cost-safe queries under on-demand bytes-scanned pricing.
- Implemented an incremental dbt model (MERGE on claim key with a 45-day reprocess window), a Type-2 provider dimension via dbt snapshots, and dbt tests (unique, not-null, relationships, accepted values, plus custom paid-vs-billed and date-sanity checks) as data-quality gates.
- Applied cost guardrails — dry-run byte estimates, per-query `maximum_bytes_billed` caps, and job-level audit queries — and scheduled daily rollup and data-quality jobs with BigQuery scheduled queries.

Before the live run, replace "Built" with "Built and runbook-verified" and drop any past-tense operational claims ("scheduled daily jobs" → "documented scheduled-query setup"). After the run, numbers observed in the run (exact row counts, test results) may replace the approximations.

## Skills line (where the resume format allows)

- Add **BigQuery** and **Google Cloud Platform** to skills *only* with the project context above visible on the same resume (project entry or summary mention). A bare skills-list claim with no project evidence invites the production-experience assumption — avoid it.
- **dbt** stays a production skill (Capital One) — no project qualifier needed.

## Honest form-answer bands

| Form question | Answer |
|---|---|
| Years of BigQuery experience | **Under 1 year — project-based** (portfolio project on a GCP free-tier sandbox; not production) |
| Years of GCP experience | **Under 1 year — project-based** (BigQuery, scheduled queries, IAM basics from the sandbox project) |
| Years of dbt experience | Production experience at Capital One (answer with the true production band) |
| "Have you used BigQuery in production?" | **No** — project/sandbox use; production warehouse experience is Redshift and Databricks |
| "Describe your BigQuery experience" (free text) | "Built a medallion warehouse project on BigQuery with dbt — partitioned/clustered star schema, incremental MERGE models, snapshot-based Type-2 dimensions, dbt data-quality tests, and on-demand cost guardrails (dry-run, bytes-billed caps, partition-filter enforcement). My production warehouse work is on Redshift and Databricks with dbt; the BigQuery project maps those patterns (distribution keys → clustering, sort keys → partitioning) onto Google Cloud." |

## Interview one-liner (when asked cold)

"My production warehouses are Redshift and Databricks with dbt. To close the GCP side I built a BigQuery medallion project — star schema, incremental models, snapshots, DQ tests, and cost guardrails — so I can speak to BigQuery's levers from hands-on work, with the Redshift/Databricks mapping explicit."

## What NOT to write

- ❌ "BigQuery (production)" / "GCP Data Engineer" as a past title
- ❌ Any throughput, cost-saving, or performance number not observed in the actual sandbox run
- ❌ "1+ years BigQuery" — the honest band is under 1 year, project-based, and it strengthens (not weakens) the production dbt/Redshift/Databricks story beside it
- ❌ Listing Dataflow, Composer, or Vertex AI as skills from this project — they are discussed as alternatives in the docs, not used
