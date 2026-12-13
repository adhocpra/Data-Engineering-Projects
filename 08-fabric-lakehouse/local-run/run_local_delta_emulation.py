#!/usr/bin/env python3
"""
Local Delta Lake emulation of the Fabric medallion design.
Author: Pravat Adhikari (GitHub: adhocpra)

IMPORTANT — honest scope:
  This is a LOCAL Delta Lake emulation of the Microsoft Fabric design in
  ../notebooks/. It is NOT a Fabric run. The Fabric free trial requires a
  Microsoft work/school account sign-in, so the live Fabric run is pending
  account access (see ../RUNBOOK.md). Nothing here claims Fabric executed:
  no OneLake, no Fabric Spark, no Data Factory, no SQL analytics endpoint,
  no Power BI Direct Lake. Those remain designed + runbook-verified only.

What this DOES execute, for real, locally:
  - The synthetic data generator (seed 42, same defaults as the runbook).
  - Bronze: string-typed CSV ingest + ingest metadata, appended to real
    Delta Lake tables (delta-rs via the `deltalake` package). Bronze claims
    are appended in two chunks so append semantics + Delta time travel can
    be verified against version history.
  - Silver: the exact notebook logic translated from PySpark to pandas —
    type enforcement, business-key dedup (latest wins, ingest tie-break),
    DQ gates with named quarantine reasons, referential checks.
  - Gold: star schema (dim_provider, dim_date 2025, fact_claims) plus
    provider-monthly and diagnosis-monthly aggregates, as Delta tables.
  - DQ assertions: sql/dq_checks_spark_sql.sql and
    sql/dq_checks_tsql_sql_endpoint.sql translated to DuckDB SQL and run
    against the Delta tables read back from disk.
  - Delta version history + a time-travel read of bronze_claims v0.

Mapping notes (Fabric notebook -> local emulation):
  - spark.read.csv(inferSchema=false)  -> pandas read_csv(dtype=str)
  - saveAsTable Delta under Tables/    -> deltalake.write_deltalake(<dir>)
  - Window row_number dedup            -> sort + drop_duplicates(keep=last)
  - decimal(18,2) casts                -> pyarrow decimal128(18,2)
  - Spark SQL / T-SQL DQ checks        -> DuckDB SQL (same assertions)

Usage:
  python -m venv .venv && .venv/bin/pip install deltalake pyarrow pandas duckdb
  .venv/bin/python local-run/run_local_delta_emulation.py

Outputs (git-ignored): local-run/output/{landing,tables}/
Evidence (committed):  local-run/evidence.json and ../LOCAL-RUN-RESULTS.md
"""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb
import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

LABEL = "local Delta Lake emulation of the Fabric design — Fabric trial run pending account"
PROJECT_ROOT = Path(__file__).resolve().parent.parent
OUTPUT_DIR = Path(__file__).resolve().parent / "output"
LANDING_DIR = OUTPUT_DIR / "landing"
TABLES_DIR = OUTPUT_DIR / "tables"
EVIDENCE_JSON = Path(__file__).resolve().parent / "evidence.json"
RESULTS_MD = PROJECT_ROOT / "LOCAL-RUN-RESULTS.md"
VALID_CLAIM_STATUSES = ["Paid", "Denied", "Pending", "PartiallyPaid"]
RUN_DATE = datetime.now(ZoneInfo("America/Chicago")).date().isoformat()


def write_table(df: pd.DataFrame, name: str, mode: str = "overwrite",
                decimal_cols: tuple[str, ...] = ()) -> Path:
    """Write a pandas frame as a real Delta table; return its path."""
    table = pa.Table.from_pandas(df, preserve_index=False)
    for col in decimal_cols:
        idx = table.schema.get_field_index(col)
        table = table.set_column(
            idx, col, table.column(col).cast(pa.decimal128(18, 2)))
    path = TABLES_DIR / name
    write_deltalake(str(path), table, mode=mode,
                    schema_mode="overwrite" if mode == "overwrite" else None)
    return path


def read_table(name: str, version: int | None = None) -> pd.DataFrame:
    dt = DeltaTable(str(TABLES_DIR / name), version=version)
    return dt.to_pyarrow_table().to_pandas()


def dedup_latest(df: pd.DataFrame, key: str, order_col: str) -> pd.DataFrame:
    """Notebook dedup: latest row per business key, _ingested_at tie-break."""
    ordered = df.sort_values([order_col, "_ingested_at"], kind="mergesort")
    return ordered.drop_duplicates(subset=[key], keep="last")


# ---------------------------------------------------------------- bronze ---
def run_bronze(batch_id: str, ingested_at: datetime) -> dict:
    counts: dict[str, int] = {}
    for name in ("providers", "encounters", "claims"):
        csv_path = LANDING_DIR / f"{name}.csv"
        df = pd.read_csv(csv_path, dtype=str, keep_default_na=False)
        df["_ingested_at"] = ingested_at
        df["_source_file"] = f"Files/bronze/{name}/{name}.csv (local landing copy)"
        df["_ingest_batch_id"] = batch_id
        df["_layer"] = "bronze"
        if name == "claims":
            # Two appends (half, then half) so append + time travel are
            # verifiable in Delta version history. Total rows unchanged.
            half = len(df) // 2
            write_table(df.iloc[:half].copy(), "bronze_claims", mode="append")
            write_table(df.iloc[half:].copy(), "bronze_claims", mode="append")
        else:
            write_table(df, f"bronze_{name}", mode="append")
        counts[f"bronze_{name}"] = len(read_table(f"bronze_{name}"))
        print(f"[bronze] bronze_{name}: {counts[f'bronze_{name}']:,} rows")
    return counts


# ---------------------------------------------------------------- silver ---
def run_silver(processed_at: datetime) -> tuple[dict, dict]:
    counts: dict[str, int] = {}
    quarantine: dict[str, dict[str, int]] = {}

    # --- providers: typed, dedup by provider_id (latest effective_date) ---
    bronze = read_table("bronze_providers")
    typed = bronze.copy()
    typed["effective_date"] = pd.to_datetime(
        typed["effective_date"], errors="coerce").dt.date
    typed["is_active"] = typed["is_active"].map(
        {"true": True, "false": False}).astype(bool)
    typed["provider_id"] = typed["provider_id"].str.strip()
    typed["_layer"] = "silver"
    typed["_silver_processed_at"] = processed_at
    providers = dedup_latest(typed, "provider_id", "effective_date")
    providers = providers[providers["provider_id"].notna()
                          & (providers["provider_id"] != "")]
    write_table(providers, "silver_providers")
    counts["silver_providers"] = len(providers)
    provider_ids = set(providers["provider_id"])

    # --- encounters: typed, dedup, orphan-provider quarantine ---
    bronze = read_table("bronze_encounters")
    typed = bronze.copy()
    typed["encounter_date"] = pd.to_datetime(
        typed["encounter_date"], errors="coerce").dt.date
    typed["length_of_stay_days"] = pd.to_numeric(
        typed["length_of_stay_days"], errors="coerce").astype("Int64")
    typed["provider_id"] = typed["provider_id"].str.strip()
    typed["_layer"] = "silver"
    typed["_silver_processed_at"] = processed_at
    deduped = dedup_latest(typed, "encounter_id", "encounter_date")
    is_orphan = ~deduped["provider_id"].isin(provider_ids)
    encounters = deduped[~is_orphan].copy()
    q_enc = deduped[is_orphan].copy()
    q_enc["_dq_failure_reason"] = "provider_id missing or not in silver_providers"
    write_table(encounters, "silver_encounters")
    write_table(q_enc, "silver_quarantine_encounters")
    counts["silver_encounters"] = len(encounters)
    counts["silver_quarantine_encounters"] = len(q_enc)
    quarantine["encounters"] = q_enc["_dq_failure_reason"].value_counts().to_dict()

    # --- claims: typed, dedup, DQ gates (first match wins, as notebook) ---
    bronze = read_table("bronze_claims")
    typed = bronze.copy()
    typed["claim_submitted_date"] = pd.to_datetime(
        typed["claim_submitted_date"], errors="coerce").dt.date
    typed["billed_amount"] = pd.to_numeric(typed["billed_amount"], errors="coerce")
    typed["paid_amount"] = pd.to_numeric(typed["paid_amount"], errors="coerce")
    typed["provider_id"] = typed["provider_id"].str.strip()
    typed["denial_reason"] = typed["denial_reason"].replace("", None)
    typed["_layer"] = "silver"
    typed["_silver_processed_at"] = processed_at
    deduped = dedup_latest(typed, "claim_id", "claim_submitted_date").copy()

    def failure_reason(row: pd.Series) -> str | None:
        if row["claim_status"] not in VALID_CLAIM_STATUSES:
            return "invalid claim_status"
        if pd.notna(row["paid_amount"]) and row["paid_amount"] < 0:
            return "negative paid_amount"
        if (pd.notna(row["paid_amount"]) and pd.notna(row["billed_amount"])
                and row["paid_amount"] > row["billed_amount"]):
            return "paid_amount exceeds billed_amount"
        if pd.isna(row["billed_amount"]):
            return "billed_amount unparseable"
        if row["claim_submitted_date"] is None or pd.isna(row["claim_submitted_date"]):
            return "claim_submitted_date unparseable"
        return None

    deduped["_dq_failure_reason"] = deduped.apply(failure_reason, axis=1)
    valid = deduped[deduped["_dq_failure_reason"].isna()].copy()
    q_claims = deduped[deduped["_dq_failure_reason"].notna()].copy()
    orphan_mask = ~valid["provider_id"].isin(provider_ids)
    orphan_claims = valid[orphan_mask].copy()
    orphan_claims["_dq_failure_reason"] = "provider_id not in silver_providers"
    valid = valid[~orphan_mask].drop(columns=["_dq_failure_reason"])
    q_claims = pd.concat([q_claims, orphan_claims], ignore_index=True)

    write_table(valid, "silver_claims",
                decimal_cols=("billed_amount", "paid_amount"))
    write_table(q_claims, "silver_quarantine_claims",
                decimal_cols=("billed_amount", "paid_amount"))
    counts["silver_claims"] = len(valid)
    counts["silver_quarantine_claims"] = len(q_claims)
    quarantine["claims"] = q_claims["_dq_failure_reason"].value_counts().to_dict()
    for table, n in counts.items():
        print(f"[silver] {table}: {n:,} rows")
    print(f"[silver] quarantine reasons (claims): {quarantine['claims']}")
    print(f"[silver] quarantine reasons (encounters): {quarantine['encounters']}")
    return counts, quarantine


# ------------------------------------------------------------------ gold ---
def run_gold() -> tuple[dict, dict]:
    counts: dict[str, int] = {}
    providers = read_table("silver_providers")
    dim_provider = providers[["provider_id", "provider_name", "specialty",
                              "facility_type", "state", "is_active"]].copy()
    write_table(dim_provider, "gold_dim_provider")
    counts["gold_dim_provider"] = len(dim_provider)

    days = pd.date_range("2025-01-01", "2025-12-31", freq="D")
    dim_date = pd.DataFrame({
        "date": [d.date() for d in days],
        "date_key": [int(d.strftime("%Y%m%d")) for d in days],
        "year": days.year, "quarter": days.quarter, "month": days.month,
        "month_name": days.strftime("%B"),
        "year_month": days.strftime("%Y-%m"),
        "day_of_week": days.strftime("%A"),
    })
    write_table(dim_date, "gold_dim_date")
    counts["gold_dim_date"] = len(dim_date)

    claims = read_table("silver_claims")
    encounters = read_table("silver_encounters")[
        ["encounter_id", "encounter_date", "encounter_type", "length_of_stay_days"]]
    fact = claims.merge(encounters, on="encounter_id", how="left")
    submitted = pd.to_datetime(fact["claim_submitted_date"])
    fact["submitted_date_key"] = submitted.dt.strftime("%Y%m%d").astype(int)
    fact["is_denied"] = (fact["claim_status"] == "Denied").astype(int)
    fact["is_paid"] = (fact["claim_status"] == "Paid").astype(int)
    billed = fact["billed_amount"].astype(float)
    paid = fact["paid_amount"].astype(float)
    fact["paid_to_billed_ratio"] = (paid / billed).where(billed > 0, 0.0)
    fact = fact[["claim_id", "encounter_id", "provider_id",
                 "patient_id_synthetic", "claim_submitted_date",
                 "submitted_date_key", "claim_status", "billed_amount",
                 "paid_amount", "paid_to_billed_ratio", "is_denied", "is_paid",
                 "denial_reason", "diagnosis_code", "encounter_date",
                 "encounter_type", "length_of_stay_days", "source_system"]]
    write_table(fact, "gold_fact_claims",
                decimal_cols=("billed_amount", "paid_amount"))
    counts["gold_fact_claims"] = len(fact)

    fact = fact.copy()
    fact["year_month"] = pd.to_datetime(
        fact["claim_submitted_date"]).dt.strftime("%Y-%m")
    fact["billed_amount"] = fact["billed_amount"].astype(float)
    fact["paid_amount"] = fact["paid_amount"].astype(float)

    agg_provider = (fact.groupby(["provider_id", "year_month"], as_index=False)
                    .agg(claim_count=("claim_id", "count"),
                         total_billed=("billed_amount", "sum"),
                         total_paid=("paid_amount", "sum"),
                         denied_count=("is_denied", "sum"),
                         avg_paid_per_claim=("paid_amount", "mean")))
    agg_provider["denial_rate"] = (agg_provider["denied_count"]
                                   / agg_provider["claim_count"])
    agg_provider = agg_provider.merge(
        dim_provider[["provider_id", "provider_name", "specialty"]],
        on="provider_id", how="left")
    agg_provider["total_billed"] = agg_provider["total_billed"].round(2)
    agg_provider["total_paid"] = agg_provider["total_paid"].round(2)
    write_table(agg_provider, "gold_agg_provider_monthly",
                decimal_cols=("total_billed", "total_paid"))
    counts["gold_agg_provider_monthly"] = len(agg_provider)

    agg_diag = (fact.groupby(["diagnosis_code", "year_month"], as_index=False)
                .agg(claim_count=("claim_id", "count"),
                     total_billed=("billed_amount", "sum"),
                     total_paid=("paid_amount", "sum"),
                     denied_count=("is_denied", "sum")))
    agg_diag["denial_rate"] = agg_diag["denied_count"] / agg_diag["claim_count"]
    agg_diag["total_billed"] = agg_diag["total_billed"].round(2)
    agg_diag["total_paid"] = agg_diag["total_paid"].round(2)
    write_table(agg_diag, "gold_agg_diagnosis_monthly",
                decimal_cols=("total_billed", "total_paid"))
    counts["gold_agg_diagnosis_monthly"] = len(agg_diag)
    for table, n in counts.items():
        print(f"[gold] {table}: {n:,} rows")

    monthly = (fact.groupby("year_month", as_index=False)
               .agg(claim_count=("claim_id", "count"),
                    total_billed=("billed_amount", "sum"),
                    total_paid=("paid_amount", "sum"),
                    denied_count=("is_denied", "sum"))
               .sort_values("year_month"))
    monthly["denial_rate_pct"] = (100 * monthly["denied_count"]
                                  / monthly["claim_count"]).round(2)
    monthly["total_billed"] = monthly["total_billed"].round(2)
    monthly["total_paid"] = monthly["total_paid"].round(2)
    aggregates = {
        "fact_claim_count": int(len(fact)),
        "total_billed": round(float(fact["billed_amount"].sum()), 2),
        "total_paid": round(float(fact["paid_amount"].sum()), 2),
        "denied_count": int(fact["is_denied"].sum()),
        "paid_count": int(fact["is_paid"].sum()),
        "overall_denial_rate_pct": round(
            100 * float(fact["is_denied"].mean()), 2),
        "paid_to_billed_ratio": round(
            float(fact["paid_amount"].sum() / fact["billed_amount"].sum()), 4),
        "monthly": monthly.to_dict("records"),
        "agg_provider_monthly_rows": int(len(agg_provider)),
        "agg_diagnosis_monthly_rows": int(len(agg_diag)),
    }
    print(f"[gold] total_billed={aggregates['total_billed']:,.2f} "
          f"total_paid={aggregates['total_paid']:,.2f} "
          f"denial_rate={aggregates['overall_denial_rate_pct']}%")
    return counts, aggregates


# --------------------------------------------------------------- DQ checks -
def run_dq_checks() -> list[dict]:
    """sql/dq_checks_*.sql assertions translated to DuckDB, run on Delta."""
    con = duckdb.connect()
    for name in ("bronze_claims", "silver_providers", "silver_encounters",
                 "silver_claims", "silver_quarantine_claims",
                 "gold_dim_provider", "gold_fact_claims",
                 "gold_agg_provider_monthly", "gold_agg_diagnosis_monthly"):
        arrow = DeltaTable(str(TABLES_DIR / name)).to_pyarrow_table()
        con.register(name, arrow)

    checks = [
        ("invalid claim_status in silver_claims (Spark SQL #3 / T-SQL #2)",
         "SELECT COUNT(*) FROM silver_claims WHERE claim_status NOT IN "
         "('Paid','Denied','Pending','PartiallyPaid')", 0),
        ("negative or over-billed paid_amount in silver_claims (Spark #4 / T-SQL #3)",
         "SELECT COUNT(*) FROM silver_claims WHERE paid_amount < 0 "
         "OR paid_amount > billed_amount", 0),
        ("duplicate claim_id keys in silver_claims (Spark #5 / T-SQL #4)",
         "SELECT COUNT(*) FROM (SELECT claim_id FROM silver_claims "
         "GROUP BY claim_id HAVING COUNT(*) > 1) d", 0),
        ("duplicate encounter_id keys in silver_encounters",
         "SELECT COUNT(*) FROM (SELECT encounter_id FROM silver_encounters "
         "GROUP BY encounter_id HAVING COUNT(*) > 1) d", 0),
        ("duplicate provider_id keys in silver_providers",
         "SELECT COUNT(*) FROM (SELECT provider_id FROM silver_providers "
         "GROUP BY provider_id HAVING COUNT(*) > 1) d", 0),
        ("orphan providers in silver_claims (Spark #6)",
         "SELECT COUNT(*) FROM silver_claims c LEFT JOIN silver_providers p "
         "ON c.provider_id = p.provider_id WHERE p.provider_id IS NULL", 0),
        ("orphan providers in gold_fact_claims (T-SQL #5)",
         "SELECT COUNT(*) FROM gold_fact_claims f LEFT JOIN gold_dim_provider p "
         "ON f.provider_id = p.provider_id WHERE p.provider_id IS NULL", 0),
        ("silver_claims vs gold_fact_claims row diff (Spark #7 / T-SQL #6)",
         "SELECT (SELECT COUNT(*) FROM silver_claims) "
         "- (SELECT COUNT(*) FROM gold_fact_claims)", 0),
        ("gold_agg_provider_monthly claim_count reconciles to fact (diff)",
         "SELECT (SELECT SUM(claim_count) FROM gold_agg_provider_monthly) "
         "- (SELECT COUNT(*) FROM gold_fact_claims)", 0),
        ("gold_agg_diagnosis_monthly claim_count reconciles to fact (diff)",
         "SELECT (SELECT SUM(claim_count) FROM gold_agg_diagnosis_monthly) "
         "- (SELECT COUNT(*) FROM gold_fact_claims)", 0),
        ("quarantine_claims non-empty, failures caught by design (Spark #2)",
         "SELECT COUNT(*) FROM silver_quarantine_claims", ">0"),
    ]
    results = []
    for label, sql, expected in checks:
        value = int(con.execute(sql).fetchone()[0])
        passed = value > 0 if expected == ">0" else value == expected
        results.append({"check": label, "value": value,
                        "expected": str(expected), "passed": bool(passed)})
        print(f"[dq] {'PASS' if passed else 'FAIL'} {label}: {value} "
              f"(expected {expected})")
    return results


# ---------------------------------------------------------- Delta history --
def delta_history() -> dict:
    history: dict[str, dict] = {}
    for path in sorted(TABLES_DIR.iterdir()):
        if not path.is_dir():
            continue
        dt = DeltaTable(str(path))
        hist = list(dt.history())
        history[path.name] = {
            "latest_version": dt.version(),
            "versions": sorted(int(h["version"]) for h in hist),
            "operations": [h.get("operation") for h in
                           sorted(hist, key=lambda h: h["version"])],
        }
    # Time travel: bronze_claims v0 holds only the first appended chunk.
    v0 = read_table("bronze_claims", version=0)
    latest = read_table("bronze_claims")
    history["bronze_claims"]["time_travel"] = {
        "version_0_rows": int(len(v0)),
        "latest_rows": int(len(latest)),
        "verified": bool(len(v0) < len(latest)),
    }
    print(f"[delta] bronze_claims versions="
          f"{history['bronze_claims']['versions']} "
          f"time-travel v0 rows={len(v0):,} latest rows={len(latest):,}")
    return history


# ------------------------------------------------------------------- main --
def main() -> int:
    print(f"=== {LABEL} ===")
    if OUTPUT_DIR.exists():
        shutil.rmtree(OUTPUT_DIR)
    LANDING_DIR.mkdir(parents=True)
    TABLES_DIR.mkdir(parents=True)

    gen = subprocess.run(
        [sys.executable,
         str(PROJECT_ROOT / "data-generator" / "generate_synthetic_healthcare.py"),
         "--output-dir", str(LANDING_DIR)],
        capture_output=True, text=True, check=True)
    print(gen.stdout.strip())

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    batch_id = f"local-run-{RUN_DATE}"
    counts: dict[str, int] = {}
    counts.update(run_bronze(batch_id, now))
    silver_counts, quarantine = run_silver(now)
    counts.update(silver_counts)
    gold_counts, aggregates = run_gold()
    counts.update(gold_counts)
    dq = run_dq_checks()
    history = delta_history()

    evidence = {
        "label": LABEL,
        "run_date": RUN_DATE,
        "fabric_executed": False,
        "fabric_blocker": ("Microsoft Fabric free trial requires a Microsoft "
                           "work/school account sign-in; no such sign-in was "
                           "available to this run, and no account was created. "
                           "Live Fabric run pending account (see RUNBOOK.md)."),
        "generator": "data-generator/generate_synthetic_healthcare.py, seed 42, defaults (120 providers / 8000 encounters)",
        "counts": counts,
        "quarantine_by_reason": quarantine,
        "gold_aggregates": aggregates,
        "dq_checks_duckdb_translation": dq,
        "dq_all_passed": all(c["passed"] for c in dq),
        "delta_history": history,
    }
    EVIDENCE_JSON.write_text(json.dumps(evidence, indent=2, default=str) + "\n",
                             encoding="utf-8")
    write_results_md(evidence)
    print(f"Evidence: {EVIDENCE_JSON}")
    print(f"Results:  {RESULTS_MD}")
    return 0 if evidence["dq_all_passed"] else 1


def write_results_md(ev: dict) -> None:
    c = ev["counts"]
    agg = ev["gold_aggregates"]
    qc = ev["quarantine_by_reason"]["claims"]
    qe = ev["quarantine_by_reason"]["encounters"]
    tt = ev["delta_history"]["bronze_claims"]["time_travel"]
    monthly_rows = "\n".join(
        f"| {m['year_month']} | {m['claim_count']:,} | {m['denied_count']:,} | "
        f"{m['denial_rate_pct']:.2f}% | {m['total_billed']:,.2f} | "
        f"{m['total_paid']:,.2f} |" for m in agg["monthly"])
    dq_rows = "\n".join(
        f"| {d['check']} | {d['value']} | {d['expected']} | "
        f"{'PASS' if d['passed'] else 'FAIL'} |"
        for d in ev["dq_checks_duckdb_translation"])
    history_rows = "\n".join(
        f"| {name} | {h['latest_version']} | "
        f"{', '.join(str(v) for v in h['versions'])} | "
        f"{', '.join(str(o) for o in h['operations'])} |"
        for name, h in sorted(ev["delta_history"].items()))
    RESULTS_MD.write_text(f"""# Local Run Results — {LABEL}

**Author:** Pravat Adhikari (GitHub: adhocpra)
**Run date:** {ev['run_date']}
**Status:** Verified local run. **Microsoft Fabric was NOT executed.** The
Fabric free trial requires a Microsoft work/school account sign-in; that
sign-in was not available for this run and no account was created. The live
Fabric trial run remains the next step (exact steps in `RUNBOOK.md`).

This file records a **{LABEL}**: the notebook logic in `notebooks/`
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
| bronze_providers | {c['bronze_providers']:,} |
| bronze_encounters | {c['bronze_encounters']:,} |
| bronze_claims | {c['bronze_claims']:,} |
| silver_providers | {c['silver_providers']:,} |
| silver_encounters | {c['silver_encounters']:,} |
| silver_quarantine_encounters | {c['silver_quarantine_encounters']:,} |
| silver_claims | {c['silver_claims']:,} |
| silver_quarantine_claims | {c['silver_quarantine_claims']:,} |
| gold_dim_provider | {c['gold_dim_provider']:,} |
| gold_dim_date | {c['gold_dim_date']:,} |
| gold_fact_claims | {c['gold_fact_claims']:,} |
| gold_agg_provider_monthly | {c['gold_agg_provider_monthly']:,} |
| gold_agg_diagnosis_monthly | {c['gold_agg_diagnosis_monthly']:,} |

## Quarantine by reason (nothing silently dropped)

Claims ({c['silver_quarantine_claims']} rows):
{chr(10).join(f"- `{reason}`: {n}" for reason, n in qc.items())}

Encounters ({c['silver_quarantine_encounters']} rows):
{chr(10).join(f"- `{reason}`: {n}" for reason, n in qe.items())}

## Gold aggregates

- Fact claims: {agg['fact_claim_count']:,}
- Total billed: {agg['total_billed']:,.2f} · Total paid: {agg['total_paid']:,.2f}
- Paid-to-billed ratio: {agg['paid_to_billed_ratio']:.4f}
- Denied: {agg['denied_count']:,} · Paid: {agg['paid_count']:,} ·
  Overall denial rate: {agg['overall_denial_rate_pct']:.2f}%

| Submitted month | Claims | Denied | Denial rate | Total billed | Total paid |
|---|---:|---:|---:|---:|---:|
{monthly_rows}

## DQ checks (DuckDB translation of `sql/dq_checks_*.sql`)

| Check | Value | Expected | Result |
|---|---:|---|---|
{dq_rows}

## Delta version history + time travel

| Table | Latest version | Versions | Operations |
|---|---:|---|---|
{history_rows}

Time-travel read verified on `bronze_claims`: version 0 returns
{tt['version_0_rows']:,} rows (first appended chunk); latest version returns
{tt['latest_rows']:,} rows (both chunks). Bronze claims were appended in two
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
""", encoding="utf-8")


if __name__ == "__main__":
    raise SystemExit(main())
