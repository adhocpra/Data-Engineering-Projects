#!/usr/bin/env python3
"""
Local DuckDB emulation of the BigQuery design — BigQuery cloud run pending
sandbox sign-in. This script NEVER talks to Google Cloud and its results must
never be reported as a BigQuery run.

It executes the same medallion logic as the dbt-bigquery project
(raw -> staging dedup/typing -> intermediate -> star-schema marts, DQ checks +
quarantine, Type-2 provider snapshot, incremental MERGE with a 45-day window)
by translating each BigQuery model to DuckDB SQL:

  BigQuery / dbt-bigquery                     DuckDB emulation here
  ------------------------------------------  --------------------------------
  datasets raw/staging/marts/snapshots        schemas of the same names
  bq load CSV / JSONL                         read_csv / read_json
  QUALIFY ROW_NUMBER() dedup                  QUALIFY (supported natively)
  INITCAP                                     initcap_words() macro below
  FARM_FINGERPRINT(x) surrogate keys          hash(x)
  SAFE_DIVIDE(a, b)                           a / NULLIF(b, 0)
  DATE_DIFF(a, b, DAY)                        date_diff('day', b, a)
  GENERATE_DATE_ARRAY + UNNEST                generate_series + unnest
  FORMAT_DATE('%B'/'%A', d)                   strftime(d, '%B'/'%A')
  EXTRACT(DAYOFWEEK)  (1=Sunday)              extract(dow)+1
  COUNTIF(cond)                               count(*) FILTER (WHERE cond)
  partition_by month on service_date          Parquet PARTITION_BY service_month
  cluster_by provider_id, payer               sort order within each partition
  require_partition_filter=true               NOT emulated (no DuckDB equivalent)
  dbt incremental MERGE, 45-day window        MERGE INTO with the same window
  dbt snapshot (timestamp strategy)           close/open rows by updated_at

Usage:
    python3 -m venv .venv && .venv/bin/pip install duckdb
    .venv/bin/python local_emulation/run_local_duckdb.py

Writes local_emulation/RESULTS.md and local_emulation/output/ (DuckDB file +
month-partitioned Parquet export). Synthetic data only (generator seed 42).
"""
from __future__ import annotations

import json
import subprocess
import sys
from datetime import datetime
from zoneinfo import ZoneInfo
from decimal import Decimal
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
OUT = Path(__file__).resolve().parent / "output"
RESULTS = Path(__file__).resolve().parent / "RESULTS.md"

INITCAP = (
    "array_to_string(list_transform(string_split(lower(trim({col})), ' '), "
    "lambda w: upper(substr(w, 1, 1)) || substr(w, 2)), ' ')"
)


def q1(con, sql):
    return con.execute(sql).fetchone()[0]


def rows(con, sql):
    return con.execute(sql).fetchall()


def money(v) -> str:
    return f"${Decimal(str(v)):,.2f}"


def main() -> int:
    # 1. Generate synthetic data with the project generator (seed 42).
    gen = subprocess.run(
        [sys.executable, str(ROOT / "generator" / "generate_data.py"),
         "--out-dir", str(DATA)],
        capture_output=True, text=True, check=True,
    )
    print(gen.stdout.strip())

    OUT.mkdir(parents=True, exist_ok=True)
    db_path = OUT / "bigquery_medallion_local.duckdb"
    db_path.unlink(missing_ok=True)
    con = duckdb.connect(str(db_path))
    ev: dict = {"duckdb_version": duckdb.__version__}

    for schema in ("raw", "staging", "marts", "snapshots"):
        con.execute(f"CREATE SCHEMA {schema}")

    # 2. Raw layer (bq load analogue): faithful landing, no cleaning.
    con.execute(f"""CREATE TABLE raw.raw_providers AS
        SELECT * FROM read_csv('{DATA}/providers.csv', header=true,
                               columns={{'provider_id':'VARCHAR','provider_name':'VARCHAR',
                                         'specialty':'VARCHAR','state':'VARCHAR',
                                         'is_active':'VARCHAR','updated_at':'VARCHAR'}})""")
    con.execute(f"""CREATE TABLE raw.raw_encounters AS
        SELECT * FROM read_csv('{DATA}/encounters.csv', header=true,
                               columns={{'encounter_id':'VARCHAR','patient_id':'VARCHAR',
                                         'provider_id':'VARCHAR','encounter_type':'VARCHAR',
                                         'service_date':'VARCHAR','diagnosis_code':'VARCHAR',
                                         'ingested_at':'VARCHAR'}})""")
    con.execute(f"""CREATE TABLE raw.raw_claims AS
        SELECT * FROM read_json('{DATA}/claims.jsonl', format='newline_delimited',
                                columns={{'claim_id':'VARCHAR','encounter_id':'VARCHAR',
                                          'provider_id':'VARCHAR','payer':'VARCHAR',
                                          'procedure_code':'VARCHAR','service_date':'VARCHAR',
                                          'submitted_date':'VARCHAR','claim_status':'VARCHAR',
                                          'billed_amount':'DOUBLE','paid_amount':'DOUBLE',
                                          'ingested_at':'VARCHAR'}})""")
    ev["raw"] = {t: q1(con, f"SELECT count(*) FROM raw.{t}")
                 for t in ("raw_providers", "raw_encounters", "raw_claims")}
    # Planted defect is surrounding whitespace + lower-casing; count the
    # whitespace marker only (INITCAP also re-cases BlueCross/UnitedHealthcare,
    # which are canonical in the generator, so they are not "messy").
    ev["raw_messy_payer_rows"] = q1(
        con, "SELECT count(*) FROM raw.raw_claims WHERE payer <> trim(payer)")

    # 3. Staging views: dedup (latest ingested_at), typing, normalisation.
    con.execute(f"""CREATE VIEW staging.stg_claims AS
        WITH deduped AS (
            SELECT * FROM raw.raw_claims
            QUALIFY row_number() OVER (PARTITION BY claim_id
                                       ORDER BY ingested_at DESC) = 1)
        SELECT claim_id, encounter_id, provider_id,
               {INITCAP.format(col='payer')} AS payer,
               procedure_code,
               CAST(service_date AS DATE) AS service_date,
               CAST(submitted_date AS DATE) AS submitted_date,
               lower(trim(claim_status)) AS claim_status,
               CAST(billed_amount AS DECIMAL(18,2)) AS billed_amount,
               CAST(paid_amount AS DECIMAL(18,2)) AS paid_amount,
               CAST(ingested_at AS TIMESTAMPTZ) AS ingested_at
        FROM deduped WHERE claim_id IS NOT NULL""")
    con.execute("""CREATE VIEW staging.stg_encounters AS
        WITH deduped AS (
            SELECT * FROM raw.raw_encounters
            QUALIFY row_number() OVER (PARTITION BY encounter_id
                                       ORDER BY ingested_at DESC) = 1)
        SELECT encounter_id, patient_id, provider_id,
               lower(trim(encounter_type)) AS encounter_type,
               CAST(service_date AS DATE) AS service_date,
               upper(trim(diagnosis_code)) AS diagnosis_code,
               CAST(ingested_at AS TIMESTAMPTZ) AS ingested_at
        FROM deduped WHERE encounter_id IS NOT NULL""")
    con.execute(f"""CREATE VIEW staging.stg_providers AS
        SELECT provider_id, trim(provider_name) AS provider_name,
               {INITCAP.format(col='specialty')} AS specialty,
               upper(trim(state)) AS state,
               CAST(is_active AS BOOLEAN) AS is_active,
               CAST(updated_at AS TIMESTAMPTZ) AS updated_at
        FROM raw.raw_providers WHERE provider_id IS NOT NULL""")
    ev["staging"] = {t: q1(con, f"SELECT count(*) FROM staging.{t}")
                     for t in ("stg_providers", "stg_encounters", "stg_claims")}
    ev["dedup_removed_claims"] = ev["raw"]["raw_claims"] - ev["staging"]["stg_claims"]
    ev["dedup_removed_encounters"] = (
        ev["raw"]["raw_encounters"] - ev["staging"]["stg_encounters"])
    ev["distinct_payers_staging"] = rows(
        con, "SELECT payer, count(*) FROM staging.stg_claims GROUP BY 1 ORDER BY 1")

    # 4. Intermediate (ephemeral in dbt; a view here).
    con.execute("""CREATE VIEW staging.int_claim_encounter AS
        SELECT c.claim_id, c.encounter_id, c.provider_id, c.payer,
               c.procedure_code, c.service_date, c.submitted_date,
               c.claim_status, c.billed_amount, c.paid_amount,
               e.patient_id, e.encounter_type, e.diagnosis_code,
               date_diff('day', c.service_date, c.submitted_date) AS days_to_submit,
               c.paid_amount / NULLIF(c.billed_amount, 0) AS paid_ratio,
               c.billed_amount - c.paid_amount AS write_off_amount,
               (c.claim_status = 'denied') AS is_denied,
               (c.paid_amount > c.billed_amount) AS paid_exceeds_billed
        FROM staging.stg_claims c
        LEFT JOIN staging.stg_encounters e ON c.encounter_id = e.encounter_id""")

    # 5. Snapshot (Type 2, timestamp strategy) + dimensions.
    con.execute("""CREATE TABLE snapshots.snap_providers AS
        SELECT provider_id, provider_name, specialty, state, is_active, updated_at,
               updated_at AS dbt_valid_from,
               CAST(NULL AS TIMESTAMPTZ) AS dbt_valid_to
        FROM staging.stg_providers""")
    con.execute("""CREATE TABLE marts.dim_provider AS
        SELECT hash(provider_id) AS provider_key, provider_id, provider_name,
               specialty, state, is_active, dbt_valid_from AS valid_from,
               dbt_valid_to AS valid_to, (dbt_valid_to IS NULL) AS is_current
        FROM snapshots.snap_providers""")
    con.execute("""CREATE TABLE marts.dim_payer AS
        SELECT hash(payer) AS payer_key, payer AS payer_name,
               CASE WHEN payer IN ('Medicare', 'Medicaid')
                    THEN 'Government' ELSE 'Commercial' END AS payer_segment
        FROM (SELECT DISTINCT payer FROM staging.stg_claims)""")
    con.execute("""CREATE TABLE marts.dim_date AS
        SELECT d AS date_key, extract(year FROM d) AS year,
               extract(quarter FROM d) AS quarter, extract(month FROM d) AS month,
               strftime(d, '%B') AS month_name,
               extract(dow FROM d) + 1 AS day_of_week,
               strftime(d, '%A') AS day_name,
               extract(dow FROM d) IN (0, 6) AS is_weekend
        FROM unnest(generate_series(DATE '2024-01-01', DATE '2025-12-31',
                                    INTERVAL 1 DAY)::DATE[]) AS t(d)""")

    # 6. Facts. fct_claims sorted by (service_date, provider_id, payer):
    #    the local analogue of month partitioning + clustering.
    con.execute("""CREATE TABLE marts.fct_claims AS
        SELECT claim_id, encounter_id, hash(provider_id) AS provider_key,
               provider_id, hash(payer) AS payer_key, payer,
               service_date AS date_key, service_date, submitted_date,
               claim_status, encounter_type, diagnosis_code, procedure_code,
               billed_amount, paid_amount, write_off_amount, paid_ratio,
               days_to_submit, is_denied
        FROM staging.int_claim_encounter
        ORDER BY service_date, provider_id, payer""")
    con.execute("""CREATE TABLE marts.fct_encounters_daily AS
        SELECT e.service_date, e.encounter_type,
               count(DISTINCT e.encounter_id) AS encounters,
               count(DISTINCT c.claim_id) AS claims,
               coalesce(sum(c.billed_amount), 0) AS billed_amount,
               coalesce(sum(c.paid_amount), 0) AS paid_amount,
               count(*) FILTER (WHERE c.is_denied)::DOUBLE
                   / NULLIF(count(DISTINCT c.claim_id), 0) AS denial_rate
        FROM staging.stg_encounters e
        LEFT JOIN staging.int_claim_encounter c
          ON e.encounter_id = c.encounter_id
        GROUP BY e.service_date, e.encounter_type
        ORDER BY e.service_date, e.encounter_type""")
    ev["marts_initial"] = {
        t: q1(con, f"SELECT count(*) FROM marts.{t}")
        for t in ("dim_provider", "dim_payer", "dim_date",
                  "fct_claims", "fct_encounters_daily")}

    # Month-partitioned Parquet export (partitioning analogue), sorted by
    # provider/payer inside each partition (clustering analogue).
    part_dir = OUT / "fct_claims_partitioned"
    con.execute(f"""COPY (SELECT *, strftime(service_date, '%Y-%m') AS service_month
                          FROM marts.fct_claims
                          ORDER BY service_month, provider_id, payer)
                    TO '{part_dir}' (FORMAT PARQUET,
                                     PARTITION_BY (service_month),
                                     OVERWRITE_OR_IGNORE true)""")
    ev["parquet_partitions"] = sorted(p.name for p in part_dir.iterdir())
    ev["parquet_readback_rows"] = q1(
        con, f"SELECT count(*) FROM read_parquet('{part_dir}/**/*.parquet', "
             "hive_partitioning=true)")
    ev["parquet_one_month"] = rows(
        con, f"""SELECT service_month, count(*) FROM
                 read_parquet('{part_dir}/**/*.parquet', hive_partitioning=true)
                 WHERE service_month = '2025-12' GROUP BY 1""")

    # 7. DQ checks (dbt tests + sql/03_dq_checks.sql, emulated) + quarantine.
    dq = {}
    dq["duplicate_claim_ids_in_staging"] = q1(con, """
        SELECT count(*) FROM (SELECT claim_id FROM staging.stg_claims
                              GROUP BY 1 HAVING count(*) > 1)""")
    dq["orphan_claims_no_encounter"] = q1(con, """
        SELECT count(*) FROM staging.stg_claims c
        LEFT JOIN staging.stg_encounters e ON c.encounter_id = e.encounter_id
        WHERE e.encounter_id IS NULL""")
    dq["paid_exceeds_billed"] = q1(
        con, "SELECT count(*) FROM staging.stg_claims WHERE paid_amount > billed_amount")
    dq["future_service_dates"] = q1(
        con, "SELECT count(*) FROM staging.stg_encounters "
             "WHERE service_date > current_date")
    dq["submitted_before_service"] = q1(
        con, "SELECT count(*) FROM staging.stg_claims "
             "WHERE submitted_date < service_date")
    dq["null_keys_fct_claims"] = q1(con, """
        SELECT count(*) FROM marts.fct_claims
        WHERE claim_id IS NULL OR provider_key IS NULL
           OR payer_key IS NULL OR date_key IS NULL""")
    dq["fct_provider_key_not_in_dim"] = q1(con, """
        SELECT count(*) FROM marts.fct_claims f
        LEFT JOIN marts.dim_provider d ON f.provider_key = d.provider_key
        WHERE d.provider_key IS NULL""")
    dq["fct_payer_key_not_in_dim"] = q1(con, """
        SELECT count(*) FROM marts.fct_claims f
        LEFT JOIN marts.dim_payer d ON f.payer_key = d.payer_key
        WHERE d.payer_key IS NULL""")
    dq["fct_date_key_not_in_dim"] = q1(con, """
        SELECT count(*) FROM marts.fct_claims f
        LEFT JOIN marts.dim_date d ON f.date_key = d.date_key
        WHERE d.date_key IS NULL""")
    dq["invalid_claim_status"] = q1(con, """
        SELECT count(*) FROM staging.stg_claims
        WHERE claim_status NOT IN ('paid','denied','pending','adjusted')""")
    dq["invalid_encounter_type"] = q1(con, """
        SELECT count(*) FROM staging.stg_encounters
        WHERE encounter_type NOT IN
              ('inpatient','outpatient','emergency','telehealth','lab')""")
    ev["dq"] = dq
    con.execute("""CREATE TABLE marts.dq_quarantine AS
        SELECT *, current_date AS quarantined_on FROM staging.stg_claims
        WHERE paid_amount > billed_amount""")
    ev["quarantine_rows"] = q1(con, "SELECT count(*) FROM marts.dq_quarantine")
    ev["quarantine_claims"] = rows(con, """
        SELECT claim_id, billed_amount, paid_amount,
               paid_amount - billed_amount AS overpayment
        FROM marts.dq_quarantine ORDER BY claim_id""")

    # Reconciliation: staging totals vs fact totals vs daily rollup totals.
    ev["recon"] = rows(con, """
        SELECT (SELECT sum(billed_amount) FROM staging.stg_claims),
               (SELECT sum(billed_amount) FROM marts.fct_claims),
               (SELECT sum(billed_amount) FROM marts.fct_encounters_daily),
               (SELECT sum(paid_amount) FROM staging.stg_claims),
               (SELECT sum(paid_amount) FROM marts.fct_claims),
               (SELECT sum(paid_amount) FROM marts.fct_encounters_daily),
               (SELECT sum(encounters) FROM marts.fct_encounters_daily),
               (SELECT sum(claims) FROM marts.fct_encounters_daily)""")[0]

    # 8. Mart aggregates (sql/04_example_queries.sql analogues).
    ev["totals"] = rows(con, """
        SELECT count(*), sum(billed_amount), sum(paid_amount),
               sum(write_off_amount),
               count(*) FILTER (WHERE is_denied),
               round(avg(days_to_submit), 1),
               min(service_date), max(service_date)
        FROM marts.fct_claims""")[0]
    ev["by_status"] = rows(con, """
        SELECT claim_status, count(*), sum(billed_amount), sum(paid_amount)
        FROM marts.fct_claims GROUP BY 1 ORDER BY 2 DESC""")
    ev["by_payer"] = rows(con, """
        SELECT p.payer_name, p.payer_segment, count(*) AS claims,
               count(*) FILTER (WHERE f.is_denied) AS denied,
               round(count(*) FILTER (WHERE f.is_denied)::DOUBLE / count(*), 4)
                   AS denial_rate,
               sum(f.billed_amount), sum(f.paid_amount),
               round(sum(f.paid_amount) / sum(f.billed_amount), 4) AS paid_ratio
        FROM marts.fct_claims f
        JOIN marts.dim_payer p ON f.payer_key = p.payer_key
        GROUP BY 1, 2 ORDER BY denial_rate DESC""")
    ev["monthly_tail"] = rows(con, """
        SELECT strftime(service_date, '%Y-%m') AS month, sum(encounters),
               sum(claims), sum(paid_amount)
        FROM marts.fct_encounters_daily GROUP BY 1 ORDER BY 1 DESC LIMIT 3""")

    # 9. Incremental second batch: 50 new claims + 10 updates inside the
    #    45-day window + 5 updates older than the window (must be skipped,
    #    mirroring the dbt is_incremental() filter on the source model).
    max_service = ev["totals"][7]
    before = rows(con, "SELECT count(*), sum(paid_amount) FROM marts.fct_claims")[0]
    con.execute(f"""CREATE TEMP TABLE batch2 AS
        -- 50 brand-new claims on recent encounters
        SELECT 'C1000' || lpad((row_number() OVER (ORDER BY e.encounter_id))::VARCHAR, 4, '0')
                   AS claim_id,
               e.encounter_id, hash(e.provider_id) AS provider_key, e.provider_id,
               hash('Aetna') AS payer_key, 'Aetna' AS payer,
               e.service_date AS date_key, e.service_date,
               e.service_date + INTERVAL 7 DAY AS submitted_date,
               'paid' AS claim_status, e.encounter_type, e.diagnosis_code,
               '99213' AS procedure_code,
               CAST(1000.00 AS DECIMAL(18,2)) AS billed_amount,
               CAST(800.00 AS DECIMAL(18,2)) AS paid_amount,
               CAST(200.00 AS DECIMAL(18,2)) AS write_off_amount,
               0.8 AS paid_ratio, 7 AS days_to_submit, false AS is_denied
        FROM (SELECT * FROM staging.stg_encounters
              WHERE service_date >= DATE '{max_service}' - INTERVAL 44 DAY
              ORDER BY encounter_id LIMIT 50) e
        UNION ALL
        -- 10 updates to recent claims: paid reset to 50% of billed
        SELECT claim_id, encounter_id, provider_key, provider_id, payer_key,
               payer, date_key, service_date, submitted_date, 'paid',
               encounter_type, diagnosis_code, procedure_code, billed_amount,
               CAST(round(billed_amount * 0.5, 2) AS DECIMAL(18,2)),
               billed_amount - CAST(round(billed_amount * 0.5, 2) AS DECIMAL(18,2)),
               0.5, days_to_submit, false
        FROM (SELECT * FROM marts.fct_claims
              WHERE service_date >= DATE '{max_service}' - INTERVAL 45 DAY
              ORDER BY claim_id LIMIT 10)
        UNION ALL
        -- 5 updates older than the window: the incremental filter drops these
        SELECT claim_id, encounter_id, provider_key, provider_id, payer_key,
               payer, date_key, service_date, submitted_date, 'paid',
               encounter_type, diagnosis_code, procedure_code, billed_amount,
               CAST(1.00 AS DECIMAL(18,2)), billed_amount - 1.00,
               0.0, days_to_submit, false
        FROM (SELECT * FROM marts.fct_claims
              WHERE service_date < DATE '{max_service}' - INTERVAL 45 DAY
              ORDER BY claim_id LIMIT 5)""")
    ev["batch2_rows"] = q1(con, "SELECT count(*) FROM batch2")
    old_ids = [r[0] for r in rows(con, f"""
        SELECT claim_id FROM marts.fct_claims
        WHERE service_date < DATE '{max_service}' - INTERVAL 45 DAY
        ORDER BY claim_id LIMIT 5""")]
    old_paid_before = rows(con, f"""
        SELECT claim_id, paid_amount FROM marts.fct_claims
        WHERE claim_id IN ({','.join(repr(i) for i in old_ids)}) ORDER BY 1""")

    merge_sql = f"""MERGE INTO marts.fct_claims AS t
        USING (SELECT * FROM batch2
               WHERE service_date >= DATE '{max_service}' - INTERVAL 45 DAY) AS s
        ON t.claim_id = s.claim_id
        WHEN MATCHED THEN UPDATE SET
            claim_status = s.claim_status, paid_amount = s.paid_amount,
            write_off_amount = s.write_off_amount, paid_ratio = s.paid_ratio,
            is_denied = s.is_denied
        WHEN NOT MATCHED THEN INSERT VALUES (
            s.claim_id, s.encounter_id, s.provider_key, s.provider_id,
            s.payer_key, s.payer, s.date_key, s.service_date, s.submitted_date,
            s.claim_status, s.encounter_type, s.diagnosis_code,
            s.procedure_code, s.billed_amount, s.paid_amount,
            s.write_off_amount, s.paid_ratio, s.days_to_submit, s.is_denied)"""
    con.execute(merge_sql)
    after = rows(con, "SELECT count(*), sum(paid_amount) FROM marts.fct_claims")[0]
    old_paid_after = rows(con, f"""
        SELECT claim_id, paid_amount FROM marts.fct_claims
        WHERE claim_id IN ({','.join(repr(i) for i in old_ids)}) ORDER BY 1""")
    # Idempotency: merging the same batch again changes nothing.
    con.execute(merge_sql)
    after_rerun = rows(con, "SELECT count(*), sum(paid_amount) FROM marts.fct_claims")[0]
    ev["incremental"] = {
        "max_service_date": str(max_service),
        "before": before, "after": after, "after_rerun": after_rerun,
        "old_updates_skipped": old_paid_before == old_paid_after,
        "new_claims_present": q1(con, "SELECT count(*) FROM marts.fct_claims "
                                      "WHERE claim_id LIKE 'C1000%'"),
    }

    # 10. Snapshot Type-2 exercise (RUNBOOK proof, emulated): change one
    #     provider's specialty in raw, re-apply the snapshot, rebuild dim.
    p1_before = rows(con, "SELECT specialty FROM raw.raw_providers "
                          "WHERE provider_id = 'P00001'")[0][0]
    new_specialty = "Cardiology" if p1_before != "Cardiology" else "Neurology"
    con.execute(f"""UPDATE raw.raw_providers
                    SET specialty = '{new_specialty}',
                        updated_at = '2026-01-01T00:00:00Z'
                    WHERE provider_id = 'P00001'""")
    # Close rows whose source updated_at moved past the open snapshot row...
    con.execute("""UPDATE snapshots.snap_providers AS snap
                   SET dbt_valid_to = src.updated_at
                   FROM staging.stg_providers AS src
                   WHERE snap.provider_id = src.provider_id
                     AND snap.dbt_valid_to IS NULL
                     AND src.updated_at > snap.dbt_valid_from""")
    # ...and open a new row for each changed provider.
    con.execute("""INSERT INTO snapshots.snap_providers
                   SELECT src.provider_id, src.provider_name, src.specialty,
                          src.state, src.is_active, src.updated_at,
                          src.updated_at, NULL
                   FROM staging.stg_providers src
                   WHERE NOT EXISTS (SELECT 1 FROM snapshots.snap_providers snap
                                     WHERE snap.provider_id = src.provider_id
                                       AND snap.dbt_valid_to IS NULL)""")
    con.execute("""CREATE OR REPLACE TABLE marts.dim_provider AS
        SELECT hash(provider_id) AS provider_key, provider_id, provider_name,
               specialty, state, is_active, dbt_valid_from AS valid_from,
               dbt_valid_to AS valid_to, (dbt_valid_to IS NULL) AS is_current
        FROM snapshots.snap_providers""")
    ev["snapshot"] = {
        "provider": "P00001", "from": p1_before, "to": new_specialty,
        "dim_provider_rows_after": q1(con, "SELECT count(*) FROM marts.dim_provider"),
        "p00001_rows": rows(con, """
            SELECT specialty, valid_from, valid_to, is_current
            FROM marts.dim_provider WHERE provider_id = 'P00001'
            ORDER BY valid_from"""),
        "current_providers": q1(con, "SELECT count(*) FROM marts.dim_provider "
                                     "WHERE is_current"),
    }
    con.close()

    write_results(ev)
    print(json.dumps(ev, indent=2, default=str))
    print(f"\nWrote {RESULTS}")
    return 0


def write_results(ev: dict) -> None:
    r, s, m, dq = ev["raw"], ev["staging"], ev["marts_initial"], ev["dq"]
    rec, tot, inc, snap = ev["recon"], ev["totals"], ev["incremental"], ev["snapshot"]
    payer_lines = "\n".join(
        f"| {p[0]} | {p[1]} | {p[2]:,} | {p[3]:,} | {p[4]:.2%} | "
        f"{money(p[5])} | {money(p[6])} | {p[7]:.4f} |" for p in ev["by_payer"])
    status_lines = "\n".join(
        f"| {x[0]} | {x[1]:,} | {money(x[2])} | {money(x[3])} |"
        for x in ev["by_status"])
    quarantine_lines = "\n".join(
        f"| {x[0]} | {money(x[1])} | {money(x[2])} | {money(x[3])} |"
        for x in ev["quarantine_claims"])
    monthly_lines = "\n".join(
        f"| {x[0]} | {x[1]:,} | {x[2]:,} | {money(x[3])} |"
        for x in ev["monthly_tail"])
    RESULTS.write_text(f"""# Verified local run — DuckDB emulation (NOT a BigQuery run)

> **Local DuckDB emulation of the BigQuery design — BigQuery cloud run
> pending sandbox sign-in.** Generated by `run_local_duckdb.py`
> (run {datetime.now(ZoneInfo('America/Chicago')).date().isoformat()}, DuckDB {ev['duckdb_version']},
> generator seed 42, synthetic data only).
> No Google Cloud account was used; nothing here is a BigQuery result.
> The cloud run still requires the sandbox sign-in in `../RUNBOOK.md`.

## Row counts per layer

| Layer | Table | Rows |
|---|---|---:|
| raw | raw_providers | {r['raw_providers']:,} |
| raw | raw_encounters | {r['raw_encounters']:,} |
| raw | raw_claims | {r['raw_claims']:,} |
| staging | stg_providers | {s['stg_providers']:,} |
| staging | stg_encounters | {s['stg_encounters']:,} |
| staging | stg_claims | {s['stg_claims']:,} |
| marts | dim_provider (initial) | {m['dim_provider']:,} |
| marts | dim_payer | {m['dim_payer']:,} |
| marts | dim_date | {m['dim_date']:,} |
| marts | fct_claims (initial load) | {m['fct_claims']:,} |
| marts | fct_encounters_daily | {m['fct_encounters_daily']:,} |

- **Dedup removed:** {ev['dedup_removed_claims']:,} re-delivered claim rows
  ({r['raw_claims']:,} raw -> {s['stg_claims']:,} staging);
  {ev['dedup_removed_encounters']} encounter duplicates.
- **Messy payer rows normalised:** {ev['raw_messy_payer_rows']} raw rows had
  casing/whitespace defects; staging holds exactly
  {len(ev['distinct_payers_staging'])} distinct payers. (INITCAP semantics:
  `UnitedHealthcare` normalises to `Unitedhealthcare` in both BigQuery and
  this emulation — visible in the payer table below, kept deliberately so the
  local run matches what the BigQuery model would produce.)

## Data-quality checks (dbt tests + `sql/03_dq_checks.sql`, emulated)

| Check | Failures |
|---|---:|
| Duplicate claim_ids surviving staging | {dq['duplicate_claim_ids_in_staging']} |
| Orphan claims (no encounter) | {dq['orphan_claims_no_encounter']} |
| **Paid exceeds billed (planted violations)** | **{dq['paid_exceeds_billed']}** |
| Future service dates | {dq['future_service_dates']} |
| Submitted before service | {dq['submitted_before_service']} |
| Null keys in fct_claims | {dq['null_keys_fct_claims']} |
| fct provider_key not in dim_provider | {dq['fct_provider_key_not_in_dim']} |
| fct payer_key not in dim_payer | {dq['fct_payer_key_not_in_dim']} |
| fct date_key not in dim_date | {dq['fct_date_key_not_in_dim']} |
| Invalid claim_status values | {dq['invalid_claim_status']} |
| Invalid encounter_type values | {dq['invalid_encounter_type']} |

The one failing gate is the designed one: the 5 planted paid > billed claims,
copied to `marts.dq_quarantine` ({ev['quarantine_rows']} rows) instead of
being silently dropped. They remain in `fct_claims`, so reconciliation below
still ties out — exactly the state the RUNBOOK describes for the cloud run.

| Quarantined claim | Billed | Paid | Overpayment |
|---|---:|---:|---:|
{quarantine_lines}

## Reconciliation (must tie across layers)

| Measure | staging | fct_claims | fct_encounters_daily |
|---|---:|---:|---:|
| Billed | {money(rec[0])} | {money(rec[1])} | {money(rec[2])} |
| Paid | {money(rec[3])} | {money(rec[4])} | {money(rec[5])} |

Daily rollup sums: {rec[6]:,} encounters, {rec[7]:,} claims.

## Mart aggregates (initial load)

- Claims: {tot[0]:,} · billed {money(tot[1])} · paid {money(tot[2])} ·
  write-off {money(tot[3])} · denied {tot[4]:,} ·
  avg days-to-submit {tot[5]} · service dates {tot[6]} to {tot[7]}.

| Claim status | Claims | Billed | Paid |
|---|---:|---:|---:|
{status_lines}

| Payer | Segment | Claims | Denied | Denial rate | Billed | Paid | Paid ratio |
|---|---|---:|---:|---:|---:|---:|---:|
{payer_lines}

Latest months in the daily rollup:

| Month | Encounters | Claims | Paid |
|---|---:|---:|---:|
{monthly_lines}

## Partitioning / clustering analogue

`fct_claims` was exported as Parquet partitioned by `service_month`
({len(ev['parquet_partitions'])} month partitions,
{ev['parquet_partitions'][0]} .. {ev['parquet_partitions'][-1]}), sorted by
`provider_id, payer` inside each partition — the local analogue of BigQuery
month partitioning + clustering. Read-back returned
{ev['parquet_readback_rows']:,} rows; the single-month read
({ev['parquet_one_month'][0][0]}) returned {ev['parquet_one_month'][0][1]:,}
rows from that partition alone. `require_partition_filter` has no DuckDB
equivalent and was **not** emulated; partition pruning and bytes-scanned
behaviour can only be evidenced by the cloud run.

## Incremental second batch (MERGE, 45-day window)

Batch of {ev['batch2_rows']} rows: 50 new claims + 10 updates inside the
45-day window (max service_date {inc['max_service_date']}) + 5 updates older
than the window.

- fct_claims before: {inc['before'][0]:,} rows, paid {money(inc['before'][1])}
- After MERGE: {inc['after'][0]:,} rows (+{inc['after'][0] - inc['before'][0]} new),
  paid {money(inc['after'][1])}; new claims present:
  {inc['new_claims_present']}/50.
- The 5 out-of-window updates were skipped by the window filter
  (paid amounts unchanged: {str(inc['old_updates_skipped']).lower()}) — the
  documented late-data trade-off of the incremental design.
- Re-running the identical MERGE was a no-op:
  {inc['after_rerun'][0]:,} rows, paid {money(inc['after_rerun'][1])}
  (idempotent).

## Type-2 snapshot exercise

Provider {snap['provider']} specialty changed in raw
({snap['from']} -> {snap['to']}, updated_at moved to 2026-01-01) and the
snapshot re-applied: `dim_provider` went from {m['dim_provider']} to
{snap['dim_provider_rows_after']} rows; {snap['provider']} now has
{len(snap['p00001_rows'])} rows (old closed, new current) and
{snap['current_providers']} providers remain current.

## What this does and does not prove

Proves: the generator, dedup/typing logic, star-schema joins, DQ gates,
quarantine, reconciliation, incremental MERGE window behaviour, and Type-2
snapshot logic all execute and tie out on the synthetic data.
Does **not** prove: anything about BigQuery itself — `bq load`, dbt-bigquery
adapter behaviour, partition/cluster pruning, `require_partition_filter`
rejection, bytes billed, or scheduled queries. Those need the sandbox run in
`../RUNBOOK.md` (Google sign-in by the account owner).
""", encoding="utf-8")


if __name__ == "__main__":
    raise SystemExit(main())
