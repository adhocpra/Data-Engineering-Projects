# Synapse / ADF → Microsoft Fabric Mapping

**Author:** Pravat Adhikari (GitHub: adhocpra)
The interview bridge: every Fabric concept in this project mapped to the Azure data services I run in production (ADF + Synapse at Kaiser Permanente; Databricks at Capital One).

| Production experience (ADF / Synapse / Databricks) | Microsoft Fabric equivalent | How it appears in this project |
|---|---|---|
| Azure Data Factory pipelines, activities, triggers | **Data Factory in Fabric** (pipelines, Copy/Notebook activities, schedules) | `pl_healthcare_medallion_daily`: Copy → 3 notebook activities with Succeeded dependencies |
| ADF linked services + datasets | Fabric **connections** + lakehouse/warehouse endpoints | Lakehouse connection for Copy source/destination; ADLS connection for the shortcut |
| ADLS Gen2 (bronze/silver/gold containers) | **OneLake** (single SaaS data lake; Files + Tables per lakehouse) | `Files/bronze/...` landing; Delta tables under `Tables/` |
| ADLS external tables / PolyBase | **OneLake shortcuts** (zero-copy virtualization) | ADLS Gen2 `landing` container shortcut into `Files/bronze/` |
| Synapse Spark pools + notebooks | Fabric **Spark compute + notebooks** (`notebookutils`, lakehouse mount `/lakehouse/default`) | PySpark notebooks 01–03; same PySpark APIs as Databricks/Synapse Spark |
| Synapse dedicated SQL pools | Fabric **Warehouse** (T-SQL, Delta-backed) | Not required here; lakehouse **SQL analytics endpoint** covers read-only T-SQL over gold |
| Synapse serverless SQL pool | Lakehouse **SQL analytics endpoint** | `sql/dq_checks_tsql_sql_endpoint.sql` assertions over Delta tables |
| Delta Lake on Databricks (Unity Catalog tables) | Delta tables in OneLake (open Parquet/Delta, V-Order optimized) | All silver/gold tables are Delta; same MERGE/dedup patterns as Databricks |
| Databricks Jobs / ADF Execute Pipeline | Fabric pipeline notebook activities + scheduling | Dependency-ordered notebook chain |
| Power BI Import / DirectQuery over Synapse | **Direct Lake** semantic models over OneLake Delta | Gold star schema → Direct Lake model (no import refresh) |
| Azure Purview / catalog | Fabric **OneLake catalog** + workspace governance | Workspace `ws_healthcare_medallion` items discoverable in OneLake catalog |
| Synapse/ADF RBAC + managed identities | Fabric **workspace roles** + OneLake security + Entra ID connections | Trial workspace roles; ADLS shortcut via Entra-authenticated connection |
| Pay-per-DWU / Spark vCores | **Fabric capacity (F-SKUs / trial capacity)** — CU-based, smoothed | Trial capacity notes in RUNBOOK; pause/avoid heavy runs |
| Git integration (ADF Git mode) | Fabric **Git integration** (Azure DevOps / GitHub) | Notebooks + pipeline JSON in this repo mirror the Git-synced layout |

## One-line version for interviews

"Fabric is the SaaS convergence of what I already run — ADF orchestration, Synapse Spark + SQL, ADLS medallion storage, and Power BI — onto OneLake with Delta everywhere and Direct Lake for BI. This project ports my production medallion pattern to that stack end to end."
