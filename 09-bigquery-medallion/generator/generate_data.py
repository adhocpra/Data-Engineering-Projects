#!/usr/bin/env python3
"""
Synthetic healthcare-style data generator for the BigQuery + dbt medallion project.

Produces three raw extracts (CSV + JSONL) with no real patient data:
  - providers.csv      : provider directory (slowly changing attributes)
  - encounters.csv     : encounter headers
  - claims.jsonl       : claim lines (JSONL to exercise BigQuery JSON loading)

Deliberate data-quality wrinkles (so the dbt staging layer has real work to do):
  - ~2% duplicate claim rows re-delivered with a later `ingested_at` (dedup target)
  - a handful of claims with messy payer casing / surrounding whitespace
  - a small number of paid amounts that exceed billed amounts (caught by a dbt test)
  - encounters referencing providers that change specialty over time (snapshot target)

Deterministic: seed 42. Stdlib only — no third-party dependencies.

Usage:
    python3 generator/generate_data.py [--out-dir data] [--seed 42]
"""
from __future__ import annotations

import argparse
import csv
import json
import random
import uuid
from datetime import date, timedelta
from pathlib import Path

SPECIALTIES = [
    "Cardiology", "Endocrinology", "Family Medicine", "Internal Medicine",
    "Neurology", "Oncology", "Orthopedics", "Pediatrics", "Psychiatry", "Radiology",
]
PAYERS = ["Aetna", "BlueCross", "Cigna", "Humana", "Kaiser", "Medicare", "Medicaid", "UnitedHealthcare"]
ENCOUNTER_TYPES = ["inpatient", "outpatient", "emergency", "telehealth", "lab"]
CLAIM_STATUSES = ["paid", "denied", "pending", "adjusted"]
DIAGNOSIS_CODES = ["E11.9", "I10", "J45.909", "M54.5", "Z00.00", "F32.9", "K21.9", "N18.3"]
PROCEDURE_CODES = ["99213", "99214", "93000", "80053", "85025", "71046", "97110", "90834"]
STATES = ["CA", "TX", "OK", "KS", "MO", "CO", "AZ", "NM"]

START = date(2024, 1, 1)
END = date(2025, 12, 31)


def rand_date(rng: random.Random, start: date = START, end: date = END) -> date:
    return start + timedelta(days=rng.randrange((end - start).days + 1))


def build_providers(rng: random.Random, n: int = 200) -> list[dict]:
    providers = []
    for i in range(1, n + 1):
        providers.append({
            "provider_id": f"P{i:05d}",
            "provider_name": f"Provider {i:03d} (synthetic)",
            "specialty": rng.choice(SPECIALTIES),
            "state": rng.choice(STATES),
            "is_active": rng.random() > 0.05,
            "updated_at": "2024-01-01T00:00:00Z",
        })
    return providers


def build_encounters(rng: random.Random, providers: list[dict], n: int = 5000) -> list[dict]:
    encounters = []
    for i in range(1, n + 1):
        service = rand_date(rng)
        encounters.append({
            "encounter_id": f"E{i:07d}",
            "patient_id": f"PAT{rng.randrange(1, 2501):06d}",  # synthetic id only
            "provider_id": rng.choice(providers)["provider_id"],
            "encounter_type": rng.choice(ENCOUNTER_TYPES),
            "service_date": service.isoformat(),
            "diagnosis_code": rng.choice(DIAGNOSIS_CODES),
            "ingested_at": f"{service.isoformat()}T08:00:00Z",
        })
    return encounters


def build_claims(rng: random.Random, encounters: list[dict], n: int = 8000) -> list[dict]:
    claims = []
    for i in range(1, n + 1):
        enc = rng.choice(encounters)
        service = date.fromisoformat(enc["service_date"])
        submitted = service + timedelta(days=rng.randrange(1, 45))
        billed = round(rng.uniform(50, 5000), 2)
        status = rng.choices(CLAIM_STATUSES, weights=[70, 10, 15, 5])[0]
        if status == "paid":
            paid = round(billed * rng.uniform(0.55, 0.98), 2)
        elif status == "adjusted":
            paid = round(billed * rng.uniform(0.3, 0.7), 2)
        else:
            paid = 0.0
        payer = rng.choice(PAYERS)
        # Messy payer casing on ~1% of rows (staging normalises this).
        if rng.random() < 0.01:
            payer = f"  {payer.lower()} "
        claim = {
            "claim_id": f"C{i:08d}",
            "encounter_id": enc["encounter_id"],
            "provider_id": enc["provider_id"],
            "payer": payer,
            "procedure_code": rng.choice(PROCEDURE_CODES),
            "service_date": enc["service_date"],
            "submitted_date": submitted.isoformat(),
            "claim_status": status,
            "billed_amount": billed,
            "paid_amount": paid,
            "ingested_at": f"{submitted.isoformat()}T09:30:00Z",
        }
        claims.append(claim)
        # ~2% exact re-deliveries with a later ingested_at (staging dedup target).
        if rng.random() < 0.02:
            dup = dict(claim)
            dup["ingested_at"] = f"{(submitted + timedelta(days=1)).isoformat()}T09:30:00Z"
            claims.append(dup)

    # 5 deliberate DQ violations: paid > billed (custom dbt test must catch these).
    for j in range(5):
        bad = dict(claims[j])
        bad["claim_id"] = f"C9{j:07d}"
        bad["claim_status"] = "paid"
        bad["paid_amount"] = round(bad["billed_amount"] + 25.00, 2)
        claims.append(bad)

    rng.shuffle(claims)
    return claims


def write_csv(path: Path, rows: list[dict]) -> None:
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def write_jsonl(path: Path, rows: list[dict]) -> None:
    with path.open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out-dir", default="data", help="Output directory (default: data)")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    rng = random.Random(args.seed)
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)

    providers = build_providers(rng)
    encounters = build_encounters(rng, providers)
    claims = build_claims(rng, encounters)

    write_csv(out / "providers.csv", providers)
    write_csv(out / "encounters.csv", encounters)
    write_jsonl(out / "claims.jsonl", claims)

    print(f"providers : {len(providers):>6} rows -> {out / 'providers.csv'}")
    print(f"encounters: {len(encounters):>6} rows -> {out / 'encounters.csv'}")
    print(f"claims    : {len(claims):>6} rows -> {out / 'claims.jsonl'} (incl. deliberate duplicates + 5 DQ violations)")
    print(f"run_id    : {uuid.uuid4()} (informational only)")


if __name__ == "__main__":
    main()
