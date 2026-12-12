# RUNBOOK — Run the Fabric Lakehouse Project on a Free Trial

**Author:** Pravat Adhikari (GitHub: adhocpra)
**Goal:** go from zero to a working medallion lakehouse + Direct Lake report, capturing portfolio evidence (screenshots + metrics) as you go.
**Time:** ~60–90 minutes of hands-on steps (plus trial provisioning waits).
**Cost:** $0 on the Fabric free trial. Trial capacity is time-boxed (60 days at time of writing — confirm on the trial page); finish the run and capture evidence well inside the window. Do not attach a paid capacity.

> Naming used throughout: workspace `ws_healthcare_medallion`, lakehouse `lh_healthcare_medallion`, pipeline `pl_healthcare_medallion_daily`.

---

## Step 0 — Before you start

- [ ] A Microsoft work/school account (Fabric trials require one; a personal outlook.com account will not start a Fabric trial — use your school/org account or create a Microsoft 365 developer tenant if needed).
- [ ] This repo cloned locally; Python 3.10+ available for the data generator.
- [ ] A `screenshots/` folder ready (create it in your local clone; it becomes portfolio evidence).

## Step 1 — Start the Fabric free trial

1. Go to **app.fabric.microsoft.com** and sign in.
2. Bottom-left account menu → **Start trial** (or the trial banner). Confirm the trial capacity is provisioned (you'll see a trial capacity assigned; provisioning can take a few minutes).
3. **Expected:** the Fabric home loads with trial capacity available. Screenshot: trial banner / capacity assignment.

*Cost notes:* trial capacity gives you F64-equivalent capacity units for the trial period. Spark runs consume CUs; at this project's scale (thousands of rows) usage is trivial. Avoid leaving large Spark sessions idle — Fabric auto-suspends, but stop sessions when done (Monitor hub → stop). When the trial ends, items become inaccessible unless moved to a paid capacity — export screenshots and notebook outputs before then.

## Step 2 — Create the workspace

1. **Workspaces → New workspace.** Name: `ws_healthcare_medallion`. License mode: **Trial** (assign the trial capacity).
2. **Expected:** empty workspace opens. Screenshot: workspace with capacity shown.

## Step 3 — Create the lakehouse

1. In the workspace: **New → Lakehouse.** Name: `lh_healthcare_medallion`. Leave "Lakehouse schemas" default.
2. **Expected:** lakehouse explorer shows `Tables` and `Files` roots, plus a SQL analytics endpoint item. Screenshot: lakehouse explorer.

## Step 4 — Generate and upload the data

1. Locally:
   ```bash
   cd data-generator
   python generate_synthetic_healthcare.py --output-dir ../sample-data
   ```
   **Expected console output:** providers ~123 rows, encounters ~8,040 rows, claims ~7,9xx rows (exact counts vary slightly with DQ injection; seed 42 is deterministic).
2. In the lakehouse explorer: **Files → New subfolder** `bronze`, then subfolders `bronze/providers`, `bronze/encounters`, `bronze/claims`.
3. Upload each CSV into its folder (**… → Upload files**): `providers.csv`, `encounters.csv`, `claims.csv`.
   - *Shortcut alternative:* follow `docs/onelake-shortcut-guide.md` to shortcut an ADLS Gen2 container instead, then adjust notebook paths as noted there.
4. **Expected:** three CSVs visible under `Files/bronze/...`. Screenshot: Files tree.

## Step 5 — Import the notebooks

1. Workspace → **Import → Notebook → From this computer** (or lakehouse → Open notebook → Import). Import `01_ingest_bronze.ipynb`, `02_silver_transform.ipynb`, `03_gold_aggregates.ipynb` from `notebooks/`.
2. Open each notebook and attach the lakehouse: **Lakehouse explorer (left) → Add lakehouse → `lh_healthcare_medallion`** (set as default).
3. **Expected:** each notebook shows the lakehouse attached; cells render. Screenshot: one notebook with lakehouse attached.

## Step 6 — Run the notebooks (first pass, manual)

Run in order; wait for each to finish (first Spark start can take a few minutes).

| Notebook | Expected output |
|---|---|
| `01_ingest_bronze` | "rows read" per dataset; `bronze_providers`, `bronze_encounters`, `bronze_claims` appear under Tables |
| `02_silver_transform` | DQ scorecard: `silver_providers` ≈ 120, `silver_encounters` < bronze (orphans quarantined), `silver_claims` < bronze; `silver_quarantine_claims` > 0 with named reasons printed |
| `03_gold_aggregates` | `gold_dim_provider`, `gold_dim_date` (365 rows), `gold_fact_claims` (= silver_claims count), both monthly aggregates created |

4. Run the Spark SQL checks (`sql/dq_checks_spark_sql.sql`) in a scratch notebook cell or the SQL endpoint; all "violations" queries must return **0**.
5. **Screenshots:** silver DQ scorecard output; Tables list showing bronze/silver/gold/quarantine; one DQ query returning 0 violations.

## Step 7 — Build and run the pipeline

1. Follow `pipeline/PIPELINE-RECREATION-GUIDE.md` to create `pl_healthcare_medallion_daily` (Copy → NB_01 → NB_02 → NB_03 → DQ check).
2. **Validate**, then **Run**. Watch the Output tab: activities succeed in dependency order.
3. **Expected:** full green run graph. Re-running bronze appends (bronze grows) while silver/gold rebuild to the same counts — note this idempotency behaviour in your run log; it is an interview talking point.
4. **Screenshot:** pipeline canvas + successful run graph with durations.

## Step 8 — SQL analytics endpoint checks

1. Open the lakehouse **SQL analytics endpoint** → New SQL query. Run `sql/dq_checks_tsql_sql_endpoint.sql`.
2. **Expected:** scorecard matches notebook counts; violations = 0; top-denied-providers query returns 10 rows.
3. **Screenshot:** T-SQL results grid.

## Step 9 — Build the Power BI semantic model + report

1. From the lakehouse: **New semantic model** (or workspace → New → Semantic model), select the five gold tables. Direct Lake is the default mode for lakehouse tables — confirm it says **Direct Lake**.
2. Build relationships, mark `gold_dim_date` as Date table, paste the DAX measures from `powerbi/dax_measures.dax` — full spec in `docs/power-bi-semantic-model.md`.
3. Build the 4 report pages per the layout spec (Executive Overview, Provider Performance, Diagnosis & Denials, Data Quality).
4. **Expected:** cards populate (Total Paid > 0, Denial Rate between 0–100%); slicers filter all visuals.
5. **Screenshots:** model view (star schema), each report page.

## Step 10 — Capture metrics for the portfolio

Record these exact numbers from your run (do not reuse anyone else's):

- [ ] Bronze row counts per table; silver row counts; quarantine counts + top failure reasons
- [ ] Gold fact row count; date-dimension row count
- [ ] Pipeline run duration per activity (from the run graph)
- [ ] Report headline numbers: Total Paid Amount, Claim Count, Denial Rate
- [ ] Trial capacity CU usage (Admin/monitoring view) for one full pipeline run, if visible

Save as `RUN-RESULTS.md` in your clone with the date. These numbers — and only these — go on the resume/portfolio.

## Step 11 — Publish

1. Push the repo to GitHub (`adhocpra`), including `screenshots/` and `RUN-RESULTS.md`.
2. Update the portfolio project entry with the architecture diagram + 2–3 screenshots.
3. Only now use the RESUME-EVIDENCE.md bullets — they are worded for a completed run.

## Troubleshooting

| Symptom | Fix |
|---|---|
| Trial won't start | Use a work/school account; check tenant trial eligibility; try a Microsoft 365 developer tenant |
| Notebook can't find CSVs | Confirm lakehouse attached as default and paths are `Files/bronze/<dataset>/<file>.csv` exactly |
| Spark session slow to start | Normal on first run (capacity warm-up); wait, don't resubmit repeatedly |
| Semantic model falls back / errors | Check gold table column types; ensure relationships use `date_key` ↔ `submitted_date_key`; refresh the model |
| Pipeline notebook activity fails | Open the notebook run output from the pipeline Output tab — the error is in the notebook, not the pipeline |
