# Local Run Results — local Delta Lake emulation of the Fabric design — Fabric trial run pending account

**Author:** Pravat Adhikari (GitHub: adhocpra)
**Run date:** 2026-12-12
**Status:** Verified local run. **Microsoft Fabric was NOT executed.** The
Fabric free trial requires a Microsoft work/school account sign-in; that
sign-in was not available for this run and no account was created. The live
Fabric trial run remains the next step (exact steps in `RUNBOOK.md`).

This file records a **local Delta Lake emulation of the Fabric design — Fabric trial run pending account**: the notebook logic in `notebooks/`
(bronze append with ingest metadata → silver typed/dedup/DQ gates with
quarantine → gold star schema + monthly aggregates) executed locally
against real Delta Lake tables (delta-rs), with the Spark SQL / T-SQL DQ
assertions in `sql/` translated to DuckDB. Reproduce with:

```bash
python -m venv .venv
.venv/bin/pip install deltalake pyarrow pandas duckdb
.venv/bin/python local-run/run_local_delta_emulation.py
```

Data: `data-generator/generate_synthetic_healthcare.py`, seed 42, defaults
(120 providers / 8,000 encounters). All data synthetic; no real PHI.

## Row counts per layer

| Table | Rows |
|---|---:|
| bronze_providers | 123 |
| bronze_encounters | 8,040 |
| bronze_claims | 7,962 |
| silver_providers | 120 |
| silver_encounters | 7,920 |
| silver_quarantine_encounters | 80 |
| silver_claims | 7,949 |
| silver_quarantine_claims | 11 |
| gold_dim_provider | 120 |
| gold_dim_date | 365 |
| gold_fact_claims | 7,949 |
| gold_agg_provider_monthly | 1,590 |
| gold_agg_diagnosis_monthly | 140 |

## Quarantine by reason (nothing silently dropped)

Claims (11 rows):
- `invalid claim_status`: 5
- `negative paid_amount`: 3
- `paid_amount exceeds billed_amount`: 3

Encounters (80 rows):
- `provider_id missing or not in silver_providers`: 80

## Gold aggregates

- Fact claims: 7,949
- Total billed: 74,100,496.11 · Total paid: 39,748,965.09
- Paid-to-billed ratio: 0.5364
- Denied: 948 · Paid: 5,449 ·
  Overall denial rate: 11.93%

| Submitted month | Claims | Denied | Denial rate | Total billed | Total paid |
|---|---:|---:|---:|---:|---:|
| 2025-01 | 252 | 31 | 12.30% | 2,358,153.15 | 1,301,868.41 |
| 2025-02 | 554 | 75 | 13.54% | 5,305,051.54 | 2,733,035.94 |
| 2025-03 | 682 | 79 | 11.58% | 6,504,268.10 | 3,583,428.63 |
| 2025-04 | 682 | 85 | 12.46% | 6,362,084.90 | 3,393,581.18 |
| 2025-05 | 663 | 70 | 10.56% | 6,046,156.47 | 3,268,024.92 |
| 2025-06 | 661 | 73 | 11.04% | 6,141,785.86 | 3,435,611.24 |
| 2025-07 | 659 | 83 | 12.59% | 6,175,779.34 | 3,249,620.25 |
| 2025-08 | 647 | 67 | 10.36% | 6,086,229.78 | 3,294,209.47 |
| 2025-09 | 673 | 96 | 14.26% | 6,415,247.12 | 3,322,159.20 |
| 2025-10 | 641 | 65 | 10.14% | 5,872,483.69 | 3,173,573.14 |
| 2025-11 | 605 | 71 | 11.74% | 5,552,220.63 | 2,948,840.74 |
| 2025-12 | 672 | 80 | 11.90% | 6,251,939.43 | 3,367,570.16 |
| 2026-01 | 496 | 63 | 12.70% | 4,501,018.04 | 2,398,967.20 |
| 2026-02 | 62 | 10 | 16.13% | 528,078.06 | 278,474.61 |

## DQ checks (DuckDB translation of `sql/dq_checks_*.sql`)

| Check | Value | Expected | Result |
|---|---:|---|---|
| invalid claim_status in silver_claims (Spark SQL #3 / T-SQL #2) | 0 | 0 | PASS |
| negative or over-billed paid_amount in silver_claims (Spark #4 / T-SQL #3) | 0 | 0 | PASS |
| duplicate claim_id keys in silver_claims (Spark #5 / T-SQL #4) | 0 | 0 | PASS |
| duplicate encounter_id keys in silver_encounters | 0 | 0 | PASS |
| duplicate provider_id keys in silver_providers | 0 | 0 | PASS |
| orphan providers in silver_claims (Spark #6) | 0 | 0 | PASS |
| orphan providers in gold_fact_claims (T-SQL #5) | 0 | 0 | PASS |
| silver_claims vs gold_fact_claims row diff (Spark #7 / T-SQL #6) | 0 | 0 | PASS |
| gold_agg_provider_monthly claim_count reconciles to fact (diff) | 0 | 0 | PASS |
| gold_agg_diagnosis_monthly claim_count reconciles to fact (diff) | 0 | 0 | PASS |
| quarantine_claims non-empty, failures caught by design (Spark #2) | 11 | >0 | PASS |

## Delta version history + time travel

| Table | Latest version | Versions | Operations |
|---|---:|---|---|
| bronze_claims | 1 | 0, 1 | WRITE, WRITE |
| bronze_encounters | 0 | 0 | WRITE |
| bronze_providers | 0 | 0 | WRITE |
| gold_agg_diagnosis_monthly | 0 | 0 | WRITE |
| gold_agg_provider_monthly | 0 | 0 | WRITE |
| gold_dim_date | 0 | 0 | WRITE |
| gold_dim_provider | 0 | 0 | WRITE |
| gold_fact_claims | 0 | 0 | WRITE |
| silver_claims | 0 | 0 | WRITE |
| silver_encounters | 0 | 0 | WRITE |
| silver_providers | 0 | 0 | WRITE |
| silver_quarantine_claims | 0 | 0 | WRITE |
| silver_quarantine_encounters | 0 | 0 | WRITE |

Time-travel read verified on `bronze_claims`: version 0 returns
3,981 rows (first appended chunk); latest version returns
7,962 rows (both chunks). Bronze claims were appended in two
chunks locally specifically so append semantics and time travel could be
verified; total bronze rows are unchanged.

Observed during the run: claim submitted dates spill into 2026-01/2026-02
(encounter date + up to 45 days), so the monthly aggregates cover 14 months
while `gold_dim_date` is the 2025 calendar by design — extending the date
dimension is a noted follow-up for the Fabric run, not silently patched here.

## What this does and does not prove

Proves: the medallion logic, DQ gates, quarantine reasons, gold model, and
DQ assertions work end to end on real Delta Lake tables with the seeded
synthetic data, and the counts above are reproducible.

Does not prove: anything running on Microsoft Fabric itself — OneLake,
Fabric Spark/notebooks, Data Factory in Fabric, the SQL analytics endpoint,
and Power BI Direct Lake are designed and runbook-verified only, pending a
work/school account sign-in to start the Fabric trial (`RUNBOOK.md`).
