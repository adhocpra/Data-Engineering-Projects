# Power BI Semantic Model Spec — Direct Lake over Gold

**Author:** Pravat Adhikari (GitHub: adhocpra)
Build this in the Fabric/Power BI UI from the gold Delta tables. Mode: **Direct Lake** (semantic model reads Delta/Parquet in OneLake directly — no import copy, no DirectQuery to a SQL endpoint).

## Tables (from lakehouse `lh_healthcare_medallion`, gold layer)

| Model table | Source Delta table | Role |
|---|---|---|
| `gold_fact_claims` | `gold_fact_claims` | Fact — one row per claim |
| `gold_dim_provider` | `gold_dim_provider` | Dimension — provider |
| `gold_dim_date` | `gold_dim_date` | Dimension — calendar (mark as Date table) |
| `gold_agg_provider_monthly` | `gold_agg_provider_monthly` | Aggregate (optional page) |
| `gold_agg_diagnosis_monthly` | `gold_agg_diagnosis_monthly` | Aggregate (optional page) |

Hide technical columns in Report view: `patient_id_synthetic`, `source_system`, `submitted_date_key` (keep for relationship), raw ID columns on dims except display names.

## Relationships (single-direction, dimension → fact)

| From (dimension) | To (fact) | Cardinality | Cross-filter |
|---|---|---|---|
| `gold_dim_provider[provider_id]` | `gold_fact_claims[provider_id]` | 1 → * | Single |
| `gold_dim_date[date_key]` | `gold_fact_claims[submitted_date_key]` | 1 → * | Single |

Mark `gold_dim_date` as the **Date table** (Table tools → Mark as date table → `date`). Set `gold_dim_date[date]` sort order on `month_name` by `month`, and on `year_month` by `date_key` if needed.

## DAX measures (paste from `powerbi/dax_measures.dax`)

1. **Total Paid Amount** — `SUM(gold_fact_claims[paid_amount])`
2. **Total Billed Amount** — `SUM(gold_fact_claims[billed_amount])`
3. **Claim Count** — `COUNTROWS(gold_fact_claims)`
4. **Denial Rate** — denied claims ÷ all claims (format %)
5. **Paid-to-Billed Ratio** — paid ÷ billed (format %)
6. **Avg Paid per Encounter** — total paid ÷ distinct encounters
7. *(optional)* **Denied Claim Count**

Format: currency measures `$#,##0`; rates `0.0%`; counts `#,##0`. Add descriptions to each measure (Modelling → Description) — reviewers read them.

## Report page layout spec

**Page 1 — Executive Overview**
- KPI cards (top row): Total Paid Amount · Claim Count · Denial Rate · Paid-to-Billed Ratio
- Line chart: Total Paid Amount by `gold_dim_date[year_month]`
- Bar chart: Claim Count by `gold_dim_provider[specialty]`
- Slicers (left rail): `gold_dim_date[year]`, `gold_dim_provider[state]`, `gold_fact_claims[claim_status]`

**Page 2 — Provider Performance**
- Table: provider_name · specialty · Claim Count · Total Paid Amount · Denial Rate · Avg Paid per Encounter (conditional formatting on Denial Rate)
- Bar chart: Denial Rate by provider_name (top 10)
- Slicer: specialty

**Page 3 — Diagnosis & Denials**
- Bar chart: Claim Count by `diagnosis_code`
- Table: denial_reason · Denied Claim Count · Total Billed Amount
- Line chart: Denial Rate by year_month

**Page 4 — Data Quality (portfolio differentiator)**
- Cards sourced from a small DQ table or the aggregate tables: silver row count, quarantine count, quarantine % (if you add `silver_quarantine_claims` to the model as a disconnected table, add measures `Quarantined Claims = COUNTROWS(silver_quarantine_claims)` and `Quarantine Rate = DIVIDE([Quarantined Claims], [Claim Count] + [Quarantined Claims])`)
- Table: `_dq_failure_reason` · count
- Text box: "Validation gates run in the silver layer, upstream of gold — invalid records never reach this report."

## Direct Lake notes (say this in interviews)

- Direct Lake reads Delta files in OneLake into VertiPaq memory on demand ("framing") — near-import speed without a scheduled import refresh; new Delta versions are picked up automatically.
- Fallback: if a query hits Direct Lake limits, it can fall back to DirectQuery against the SQL analytics endpoint — design gold tables to stay within guardrails (reasonable row counts/columns) to avoid fallback.
- This is why gold is a clean star schema: Direct Lake + star schema is the Fabric-native BI pattern, replacing Synapse dedicated-pool + Power BI Import/DirectQuery.
