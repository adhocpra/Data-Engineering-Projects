# Pipeline Recreation Guide — Data Factory in Fabric

**Author:** Pravat Adhikari (GitHub: adhocpra)
**Pipeline:** `pl_healthcare_medallion_daily` (definition: `fabric_data_factory_pipeline.json`)

Fabric workspaces do not always offer a one-click JSON import for Data Factory pipelines (availability varies by tenant and by whether Git integration / deployment pipelines are enabled). This guide recreates the exact pipeline in the UI in ~10 minutes. If your workspace supports **Git integration**, you can instead commit the JSON under the workspace's Data Factory folder and sync — the activity names and dependencies below match the JSON one-for-one.

## What you are building

```
Copy_LandingFiles_To_BronzeFiles
        │  (Succeeded)
        ▼
NB_01_Ingest_Bronze
        │  (Succeeded)
        ▼
NB_02_Silver_Transform
        │  (Succeeded)
        ▼
NB_03_Gold_Aggregates
        │  (Succeeded)
        ▼
DQ_Check_SQL_Endpoint   (optional Script activity)
```

## Step-by-step (Fabric UI)

1. Open your workspace → **New → Data pipeline**. Name it `pl_healthcare_medallion_daily`.
2. **Copy activity (landing):**
   - Activities pane → **Move & transform → Copy data**. Rename it `Copy_LandingFiles_To_BronzeFiles`.
   - Source: **Lakehouse** → lakehouse `lh_healthcare_medallion`, folder `Files/staging` (or your ADLS Gen2 shortcut folder — see `docs/onelake-shortcut-guide.md`), file format **DelimitedText**, header row on.
   - Destination: **Lakehouse** → same lakehouse, folder `Files/bronze`.
   - *Trial shortcut:* if you uploaded CSVs straight into `Files/bronze/...` by hand (RUNBOOK step 4), you may leave this Copy activity disabled for the first run and enable it once staging is wired. Note that choice in your run log.
3. **Notebook activities (×3):**
   - Activities pane → **Transform → Notebook**. Add three, rename them `NB_01_Ingest_Bronze`, `NB_02_Silver_Transform`, `NB_03_Gold_Aggregates`.
   - In each, **Settings → Notebook**: pick the matching imported notebook (`01_ingest_bronze`, `02_silver_transform`, `03_gold_aggregates`) and confirm the lakehouse `lh_healthcare_medallion` is attached as the default lakehouse.
4. **Dependencies:** drag the green **Succeeded** arrow from each activity to the next, in the order shown above (Copy → NB_01 → NB_02 → NB_03).
5. **DQ check (optional but recommended):**
   - Add a **Script** activity named `DQ_Check_SQL_Endpoint`, connected to the lakehouse **SQL analytics endpoint**, and paste the assertions from `sql/dq_checks_tsql_sql_endpoint.sql`. Connect it after `NB_03_Gold_Aggregates` (Succeeded).
6. **Parameter (optional):** Pipeline → Parameters → add `run_date` (string, default `2025-01-01`) to mirror the JSON.
7. **Validate → Run:** click **Validate** (fix any red badges), then **Run**. Watch the **Output** tab: each activity should end **Succeeded** in order. Screenshot the run graph for the portfolio.

## Expected result

- Bronze tables gain rows; silver tables rebuild with quarantine counts > 0 (the generator injects DQ failures on purpose); gold tables rebuild.
- A failed notebook stops the chain — silver/gold do **not** run on stale bronze. That dependency behaviour is the point: it mirrors ADF `Succeeded` dependency conditions from production pipelines.

## ADF → Fabric notes (for interviews)

- Notebook activities in Fabric Data Factory are the direct analogue of ADF Notebook / Databricks Notebook activities.
- The Copy activity is the same conceptual copy engine as ADF, with Lakehouse/OneLake connectors replacing ADLS linked services + datasets.
- Scheduling: use the pipeline **Schedule** (or an Activator trigger) — the ADF trigger/schedule mental model carries over.
