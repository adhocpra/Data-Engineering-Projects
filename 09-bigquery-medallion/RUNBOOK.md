# RUNBOOK — Run this project on a GCP free-tier sandbox

Exact steps for Basant to execute the project end to end. Total hands-on time: roughly 45–60 minutes the first time. Everything below stays inside BigQuery's free tier if the cost guardrails in §8 are followed.

**Free-tier facts to know before starting**
- BigQuery **sandbox**: a project with no billing account attached gets free-tier limits automatically — 1 TB of query processing per month and 10 GB of storage free, with some sandbox restrictions (no streaming inserts, no DML beyond limits, tables expire after 60 days in sandbox-only projects). This project only uses load jobs + queries + DDL, all sandbox-compatible. Note: dbt's incremental `MERGE` and snapshots use DML — in a pure sandbox, DML is limited; if a MERGE is rejected, attach a billing account (still free within the monthly 1 TB) or run `dbt build --full-refresh` to rebuild tables instead. The cleanest path is: **create the project, attach a billing account, stay inside the free 1 TB/month, and set a $1 budget alert** (§8). With this dataset (~13k rows, a few MB), a full build scans well under 1 GB.
- Load jobs (`bq load`) are **free** — you pay for storage and query scans, not loading.
- On-demand query pricing beyond the free tier is per TiB scanned (US pricing has historically been $6.25/TiB with the first 1 TiB/month free). Verify the current rate on the BigQuery pricing page before running; the guardrails below make accidental spend very hard either way.

---

## 1. Create the GCP project

1. Go to [console.cloud.google.com](https://console.cloud.google.com) and sign in with the Google account you use for portfolio work.
2. Top bar → project picker → **New project**. Name it e.g. `pravat-bq-medallion`. Note the generated **Project ID** (e.g. `pravat-bq-medallion-123456`) — this is your `GCP_PROJECT` everywhere below.
3. Attach a billing account (Billing → link) **or** leave it in sandbox mode and accept the DML caveat above. Recommended: attach billing + set the budget alert in §8 first.
4. Enable the APIs: **APIs & Services → Enable APIs** → enable **BigQuery API**. (Cloud Storage API only if you choose the GCS load variant.)
5. Set a budget alert now, before running anything: **Billing → Budgets & alerts → Create budget** → scope: this project → amount **$1** → alert thresholds 50% / 90% / 100% → your email. A budget alert emails you; it does not hard-stop spend — the hard stops are the bytes-billed caps in §8.

## 2. Install local tooling

```bash
# Google Cloud CLI (includes bq): https://cloud.google.com/sdk/docs/install
gcloud --version
bq version

# Python 3.10+ and dbt-bigquery in a venv
python3 -m venv .venv && source .venv/bin/activate
pip install dbt-bigquery
dbt --version   # confirm the bigquery adapter is listed
```

## 3. Authenticate

```bash
gcloud auth login                                   # browser sign-in (interactive)
gcloud config set project YOUR_GCP_PROJECT_ID
gcloud auth application-default login               # ADC — this is what dbt uses
export GCP_PROJECT=YOUR_GCP_PROJECT_ID
```

`dbt/profiles.yml.example` uses `method: oauth`, which reads the Application Default Credentials created by the last command. No service-account key file is needed for local runs — avoid creating one.

## 4. Generate the synthetic data

```bash
cd bigquery-medallion-project
python3 generator/generate_data.py
```

**Expected output** (row counts are deterministic with seed 42; the claims count includes the planted duplicates and 5 DQ violations):

```
providers :    200 rows -> data/providers.csv
encounters:   5000 rows -> data/encounters.csv
claims    :   ~8170 rows -> data/claims.jsonl (incl. deliberate duplicates + 5 DQ violations)
```

## 5. Create datasets and load raw

```bash
bash scripts/01_create_datasets.sh     # raw / staging / marts / snapshots, location US
bash scripts/02_load_raw.sh data       # bq load CSV + JSONL, then prints row counts
```

**Expected:** `raw_providers` 200 rows, `raw_encounters` 5,000 rows, `raw_claims` equal to the generator's claims count. Spot-check in the console: BigQuery → your project → `raw` dataset. (SQL alternative for dataset creation: `sql/01_create_datasets.sql`.)

## 6. Configure dbt

```bash
cp dbt/profiles.yml.example ~/.dbt/profiles.yml
# edit: replace YOUR_GCP_PROJECT_ID (keep maximum_bytes_billed as-is)
export GCP_PROJECT=YOUR_GCP_PROJECT_ID   # _sources.yml reads this env var
cd dbt
dbt debug     # must end with "All checks passed!"
```

If `dbt debug` fails on connection: re-run `gcloud auth application-default login`, confirm `gcloud config get-value project`, and confirm the BigQuery API is enabled (§1.4).

## 7. Build (snapshot → models → tests)

```bash
dbt build
```

`dbt build` runs everything in dependency order: snapshot first (dim_provider depends on it), then staging views, the ephemeral intermediate, marts, and all tests interleaved. Run it a second time to see the incremental path: `fct_claims` should report a MERGE over only the 45-day window instead of a full create.

**Expected test results — read this before panicking:**

| Result | Meaning |
|---|---|
| All `unique` / `not_null` / `relationships` / `accepted_values` tests **pass** | Dedup, typing, and star-schema keys are correct. |
| `assert_paid_not_exceeds_billed` **fails with exactly 5 rows** | ✅ Working as designed — those are the 5 planted paid > billed claims. The gate caught them. |
| `assert_no_future_service_dates` **passes** | No future-dated encounters; no claim submitted before service. |

To finish with a fully green build (optional, for screenshots): quarantine the 5 bad claims, then re-run:

```sql
-- Run once in the console; keeps the violations visible instead of deleting silently
CREATE OR REPLACE TABLE `YOUR_GCP_PROJECT_ID.marts.dq_quarantine` AS
SELECT *, CURRENT_DATE() AS quarantined_on
FROM `YOUR_GCP_PROJECT_ID.staging.stg_claims`
WHERE paid_amount > billed_amount;
```

…then exclude them in `stg_claims` is *not* recommended for the portfolio version — leaving the failing test visible demonstrates the gate. Decide per audience; either state is honest as long as the README matches.

**Verify the physical design landed** (console or `bq show`):

```bash
bq show --format=prettyjson $GCP_PROJECT:marts.fct_claims | grep -A3 -i "partition\|cluster"
```

Expected: month partitioning on `service_date`, clustering on `provider_id, payer`, and `requirePartitionFilter: true`. Then run the queries in `sql/04_example_queries.sql` and confirm Q1–Q3 return rows; run the no-filter version of Q1 and confirm BigQuery **rejects** it (partition filter required).

**Exercise the snapshot (Type-2 proof):** change one provider's specialty in raw and re-snapshot:

```sql
UPDATE `YOUR_GCP_PROJECT_ID.raw.raw_providers`
SET specialty = 'Cardiology', updated_at = CURRENT_TIMESTAMP()
WHERE provider_id = 'P00001';
```

```bash
dbt snapshot && dbt run --select dim_provider
```

Expected: `dim_provider` now holds two rows for `P00001` — the old one closed (`valid_to` set, `is_current = false`), the new one current.

## 8. Cost guardrails (do not skip)

1. **Dry-run first** for any ad-hoc query: `bq query --dry_run --use_legacy_sql=false 'SELECT ...'` prints estimated bytes before anything runs. In the console, the validator shows the same estimate top-right.
2. **Bytes-billed caps:** dbt is already capped at 1 GB/query via `maximum_bytes_billed` in `profiles.yml`. For console queries: Query settings → Advanced options → Maximum bytes billed → set `1000000000` while learning.
3. **Partition filters:** every query against `fct_claims` / `fct_encounters_daily` must filter `service_date` — the tables enforce it. See `sql/02_cost_guardrails.sql`.
4. **Budget alert:** the $1 budget from §1.5. It notifies; the caps above are what actually prevent spend.
5. **Audit weekly:** the `INFORMATION_SCHEMA.JOBS_BY_PROJECT` query at the end of `sql/02_cost_guardrails.sql` shows real bytes billed per job.
6. **Where billing could start:** only if monthly query scans exceed the free 1 TB, storage exceeds 10 GB, or you use features outside the free tier (e.g. BI Engine reservations, streaming inserts). This project's full build scans a few hundred MB at most — two orders of magnitude under the free allowance. The realistic risk is a forgotten scheduled query scanning a large table daily; the scheduled queries in §9 run against MB-sized tables and are capped by design.

## 9. Scheduled queries (lightweight orchestration)

BigQuery scheduled queries run one SQL statement on a cron schedule — no infrastructure, no Composer cluster cost. Set up both jobs from `sql/05_scheduled_queries.sql`:

1. Console → BigQuery → open a query tab, paste **Job A** (daily rollup).
2. **Schedule** (clock icon) → name `daily-encounter-rollup` → repeats **Daily 06:00** (your timezone) → destination table `marts.fct_encounters_daily`, write preference **Overwrite** → Save. First save prompts to enable the **BigQuery Data Transfer API** — accept.
3. Repeat for **Job B** (DQ quarantine): destination `marts.dq_quarantine`, write preference **Append**, daily 06:30.
4. Verify: BigQuery → **Scheduled queries** tab shows both; use **Run now** once and confirm the destination tables update.

**When to outgrow this:** scheduled queries have no cross-job dependencies, limited retries/alerting, and no code-review workflow. The step up is **Dataform** (Google-native, git-backed SQL workflows with dependency graphs — free, and dbt-like) for pure-BigQuery pipelines, or **Cloud Composer** (managed Airflow, ~$300+/month baseline) when orchestration spans multiple systems — the same Airflow skills from the Databricks/Redshift world, hosted by Google. For two daily SQL jobs, scheduled queries are the right-sized choice; saying so in an interview is the point.

## 10. Teardown

```bash
# Remove datasets (and everything in them)
for ds in raw staging marts snapshots; do bq rm -r -f $GCP_PROJECT:$ds; done
# Delete any scheduled queries in the console (Scheduled queries tab)
# Optional, full stop: gcloud projects delete $GCP_PROJECT
```

Deleting the project stops all storage charges. Keep the repo — the project recreates from §1 in under an hour.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `dbt debug` connection error | Re-run `gcloud auth application-default login`; check `GCP_PROJECT` env var is exported in the same shell |
| "Dataset not found in location US" | A dataset was created in another location; recreate all in `US` (cross-location joins fail) |
| MERGE/snapshot DML rejected | Sandbox restriction — attach a billing account, or use `dbt build --full-refresh` |
| Query rejected: "partition filter required" | Working as designed — add a `service_date` filter |
| Incremental MERGE rejected over partition filter | dbt-bigquery normally adds the partition predicate to its MERGE; if your adapter version does not, add the `partitions` config to `fct_claims` or run `dbt build --full-refresh` once and note the adapter version in the README |
| `relationships` test fails on `provider_key` | Snapshot hasn't run yet — `dbt build` (not `dbt run`) so the snapshot lands first |
| Autodetect guessed a column type wrong | Inspect `bq show raw.raw_claims`; staging casts defensively, but fix the load with an explicit `--schema` if a column landed as STRING unexpectedly |

## After the run — update the portfolio honestly

1. Paste real outputs into README (row counts, test results, one dry-run byte estimate). Only numbers you actually saw.
2. Update the README status line from "code-complete; runbook-verified" to "run on GCP free-tier sandbox, <date>".
3. Apply the resume language from `RESUME-EVIDENCE.md` — project-scoped, "under 1 year" band for BigQuery/GCP on forms.
