# Healthcare Medallion Lakehouse on Microsoft Fabric

**Author:** Pravat Adhikari · GitHub: [adhocpra](https://github.com/adhocpra)
**Status:** Verified local run (2026-12-12) — a **local Delta Lake emulation of the Fabric design — Fabric trial run pending account**. The medallion logic was executed end to end locally on real Delta Lake tables (`LOCAL-RUN-RESULTS.md`); **Microsoft Fabric itself was not executed**, because the Fabric free trial requires a Microsoft work/school account sign-in. The live Fabric run is the next step (`RUNBOOK.md`). No production Fabric claim is made; production experience behind this design is Azure Data Factory + Synapse (Kaiser Permanente) and Databricks (Capital One).

A medallion (bronze → silver → gold) lakehouse for synthetic healthcare claims data, ported from my production ADF/Synapse/Databricks patterns to Microsoft Fabric: OneLake storage, PySpark notebooks, Data Factory orchestration, a SQL analytics endpoint, and a Power BI **Direct Lake** semantic model.

> All data is synthetic. No real PHI anywhere in this project.

## Verified local run (2026-12-12)

`local-run/run_local_delta_emulation.py` executes the notebook logic locally — generator (seed 42) → bronze Delta append with ingest metadata → silver typed/dedup/DQ gates with quarantine → gold star schema + monthly aggregates — on real Delta Lake tables, with the Spark SQL / T-SQL DQ assertions translated to DuckDB. Full evidence: [`LOCAL-RUN-RESULTS.md`](LOCAL-RUN-RESULTS.md) and `local-run/evidence.json`.

- Bronze: providers 123 · encounters 8,040 · claims 7,962
- Silver: providers 120 · encounters 7,920 · claims 7,949
- Quarantine: 11 claims (invalid claim_status 5, negative paid_amount 3, paid_amount exceeds billed_amount 3) + 80 encounters (provider_id missing or not in silver_providers) — nothing silently dropped
- Gold: dim_provider 120 · dim_date 365 · fact_claims 7,949 · agg_provider_monthly 1,590 · agg_diagnosis_monthly 140; total billed 74,100,496.11, total paid 39,748,965.09, denial rate 11.93%
- DQ checks: 11/11 PASS (0 violations on every assertion)
- Delta time travel verified: `bronze_claims` version 0 = 3,981 rows (first appended chunk), latest = 7,962 rows

**Fabric-blocked next step:** start the Fabric free trial with a Microsoft work/school account, then follow `RUNBOOK.md` (workspace + lakehouse → upload CSVs → import notebooks → Data Factory pipeline → SQL endpoint checks → Direct Lake model → screenshots). Until that run happens, OneLake, Fabric Spark, Data Factory in Fabric, the SQL analytics endpoint, and Direct Lake are designed and runbook-verified only — not executed.

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        GEN[Python synthetic<br/>data generator] --> CSV[claims / encounters /<br/>providers CSVs]
        ADLS[ADLS Gen2 landing<br/>container] -.->|OneLake shortcut<br/>zero-copy| LAND
    end
    CSV --> LAND[Files/bronze landing<br/>in OneLake]
    subgraph Fabric["Microsoft Fabric — lh_healthcare_medallion"]
        LAND --> B[(Bronze Delta<br/>append-only +<br/>ingest metadata)]
        B --> S[(Silver Delta<br/>typed · deduped ·<br/>DQ-gated)]
        S --> Q[(Quarantine Delta<br/>named failure reasons)]
        S --> G[(Gold Delta<br/>star schema +<br/>monthly aggregates)]
        G --> SQL[SQL analytics<br/>endpoint · T-SQL]
        G --> PBI[Power BI semantic model<br/>Direct Lake]
    end
    DF[Data Factory in Fabric<br/>pl_healthcare_medallion_daily] -.->|Copy + notebook<br/>activities| Fabric
```

## What this demonstrates

- **Medallion engineering designed for Fabric, verified locally on Delta Lake:** bronze landing in `Files/` + append-only Delta tables; silver with type enforcement, business-key dedup, referential checks, and a **quarantine table with named failure reasons** (nothing silently dropped); gold as a report-ready star schema plus monthly aggregates.
- **Shift-left data quality:** validation gates run in silver, upstream of gold and Power BI — invalid records never reach a report. The generator injects duplicates, invalid statuses, negative/over-billed payments, and orphan providers on purpose so the gates have real failures to catch.
- **Fabric-native orchestration:** a Data Factory pipeline (`Copy → NB_01 → NB_02 → NB_03 → DQ check`) with Succeeded dependencies, mirroring production ADF patterns.
- **OneLake shortcuts:** ADLS Gen2 virtualized into the lakehouse with zero copy (guide in `docs/onelake-shortcut-guide.md`), contrasted with Copy-to-bronze for governed, replayable landing.
- **Direct Lake BI:** Power BI semantic model directly over gold Delta tables — no import refresh — with 6+ DAX measures and a 4-page report spec (`docs/power-bi-semantic-model.md`).
- **Dual SQL surfaces:** Spark SQL in notebooks and T-SQL on the SQL analytics endpoint, both running the same DQ assertions (`sql/`).

## Repository layout

```
data-generator/   generate_synthetic_healthcare.py  (synthetic CSVs, seeded, DQ issues injected)
notebooks/        01_ingest_bronze · 02_silver_transform · 03_gold_aggregates  (.ipynb + .py)
pipeline/         fabric_data_factory_pipeline.json + PIPELINE-RECREATION-GUIDE.md
sql/              dq_checks_spark_sql.sql · dq_checks_tsql_sql_endpoint.sql
powerbi/          dax_measures.dax
docs/             power-bi-semantic-model.md · onelake-shortcut-guide.md · synapse-adf-to-fabric-mapping.md
local-run/        run_local_delta_emulation.py + evidence.json  (verified local Delta Lake emulation)
LOCAL-RUN-RESULTS.md  counts, quarantine reasons, gold aggregates, DQ + Delta history from the local run
RUNBOOK.md        exact Fabric-trial steps, expected outputs, screenshot checklist
INTERVIEW-PREP.md Fabric Q&A grounded in this project + production ADF/Synapse/Databricks
RESUME-EVIDENCE.md truthful bullets + honest experience bands
```

## Run it

**Locally (verified, no Fabric account needed):**

```bash
python -m venv .venv
.venv/bin/pip install deltalake pyarrow pandas duckdb
.venv/bin/python local-run/run_local_delta_emulation.py
```

This regenerates the seeded data, rebuilds every Delta table under `local-run/output/` (git-ignored), reruns the DQ assertions, and rewrites `LOCAL-RUN-RESULTS.md` + `local-run/evidence.json`.

**On Fabric (pending work/school account):** follow `RUNBOOK.md`: start a Fabric trial → create workspace + lakehouse → generate/upload CSVs → import notebooks → build the pipeline → run → build the Direct Lake model → capture screenshots. Expected outputs are listed per step and should match the local counts above (same generator seed; quarantine counts > 0 by design).

## Synapse / ADF → Fabric mapping (interview bridge)

| Production (ADF / Synapse / Databricks) | Microsoft Fabric | In this project |
|---|---|---|
| ADF pipelines & activities | Data Factory in Fabric | Copy + notebook chain with dependencies |
| ADLS Gen2 medallion containers | OneLake (Files + Tables) | `Files/bronze` landing; Delta under `Tables/` |
| ADLS external tables | OneLake shortcuts | ADLS `landing` shortcut into the lakehouse |
| Synapse Spark pools | Fabric Spark + notebooks | PySpark 01–03 (`notebookutils`, `/lakehouse/default`) |
| Synapse dedicated SQL pools | Warehouse / SQL analytics endpoint | T-SQL DQ checks over gold Delta |
| Delta on Databricks | Delta in OneLake (V-Order) | Silver/gold Delta tables |
| Power BI Import / DirectQuery | Direct Lake | Semantic model over gold star schema |
| DWU / vCore billing | Fabric capacity (CU-based) | Trial-capacity notes in RUNBOOK |

Full table: `docs/synapse-adf-to-fabric-mapping.md`.

## Design decisions worth defending

- **Bronze is string-typed and append-only.** Type enforcement belongs in silver, where failures can be quarantined with reasons instead of failing the load.
- **Dedup keeps the latest row per business key** (`claim_id`, `encounter_id`, `provider_id`) with an ingest-timestamp tie-break — deterministic and replayable.
- **Gold is a full rebuild at this scale** (idempotent, easy to verify). Production evolution: incremental Delta `MERGE` on `claim_id` with a submission-date watermark — same pattern as my Databricks pipelines.
- **Denial rate lives in DAX and in gold aggregates** — semantic-model consumers and SQL-endpoint consumers get consistent numbers.

## Honest scope

This is a portfolio project built to close a Fabric skills gap from an adjacent production base (ADF/Synapse/Databricks). The medallion design is verified end to end locally on Delta Lake with synthetic data; the Fabric-native surfaces (OneLake, Fabric Spark, Data Factory, SQL endpoint, Direct Lake) are designed and runbook-verified, pending a work/school account to run the Fabric trial. It does not claim production Fabric operations, HIPAA workloads on Fabric, or enterprise capacity management.
