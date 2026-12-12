#!/usr/bin/env python3
"""
Synthetic Healthcare Data Generator
Author: Pravat Adhikari (GitHub: adhocpra)

Generates synthetic-only claims / encounters / providers CSVs for a
Microsoft Fabric medallion lakehouse portfolio project.

No real PHI. All names, IDs, and codes are fabricated.
Intentionally injects data-quality issues (duplicates, nulls, invalid
status codes, out-of-range amounts, late-arriving rows) so the silver
layer has real work to do: dedup, type enforcement, DQ checks, quarantine.

Usage:
    python generate_synthetic_healthcare.py --output-dir ../sample-data
    python generate_synthetic_healthcare.py --output-dir ./out --claims 20000 --seed 42

Output files:
    providers.csv
    encounters.csv
    claims.csv
"""

from __future__ import annotations

import argparse
import csv
import random
import uuid
from datetime import date, timedelta
from pathlib import Path


SPECIALTIES = [
    "Cardiology", "Endocrinology", "Family Medicine", "Internal Medicine",
    "Neurology", "Oncology", "Orthopedics", "Pediatrics", "Psychiatry",
    "Radiology",
]
FACILITY_TYPES = ["Hospital", "Clinic", "Outpatient Center", "Telehealth"]
STATES = ["OK", "TX", "KS", "CO", "NM", "AR", "MO"]
ENCOUNTER_TYPES = ["Inpatient", "Outpatient", "Emergency", "Telehealth", "Preventive"]
DIAGNOSIS_CODES = [
    ("E11.9", "Type 2 diabetes mellitus"),
    ("I10", "Essential hypertension"),
    ("J45.909", "Asthma, unspecified"),
    ("M54.50", "Low back pain"),
    ("F41.9", "Anxiety disorder"),
    ("K21.9", "Gastro-esophageal reflux disease"),
    ("Z00.00", "General adult medical examination"),
    ("I25.10", "Atherosclerotic heart disease"),
    ("N39.0", "Urinary tract infection"),
    ("J06.9", "Acute upper respiratory infection"),
]
CLAIM_STATUSES = ["Paid", "Denied", "Pending", "PartiallyPaid"]
DENIAL_REASONS = [
    "Missing prior authorization",
    "Duplicate claim",
    "Invalid diagnosis code",
    "Service not covered",
    "Late filing",
    "",
]
FIRST_NAMES = ["Alex", "Jordan", "Taylor", "Morgan", "Casey", "Riley", "Jamie", "Avery"]
LAST_NAMES = ["Nguyen", "Smith", "Patel", "Garcia", "Johnson", "Brown", "Kim", "Ali"]


def daterange(start: date, days: int, rng: random.Random) -> date:
    return start + timedelta(days=rng.randint(0, days - 1))


def generate_providers(n: int, rng: random.Random) -> list[dict]:
    rows = []
    for i in range(1, n + 1):
        rows.append({
            "provider_id": f"PRV-{i:05d}",
            "provider_name": f"{rng.choice(FIRST_NAMES)} {rng.choice(LAST_NAMES)}, MD",
            "specialty": rng.choice(SPECIALTIES),
            "facility_type": rng.choice(FACILITY_TYPES),
            "state": rng.choice(STATES),
            "npi_synthetic": f"9{rng.randint(100000000, 999999999)}",
            "is_active": rng.choice(["true", "true", "true", "false"]),
            "effective_date": daterange(date(2024, 1, 1), 365, rng).isoformat(),
        })
    # Inject 3 duplicate provider rows (same provider_id, later effective_date)
    for dup in rows[:3]:
        clone = dict(dup)
        clone["effective_date"] = "2025-06-15"
        rows.append(clone)
    return rows


def generate_encounters(n: int, providers: list[dict], rng: random.Random) -> list[dict]:
    rows = []
    provider_ids = [p["provider_id"] for p in providers]
    for i in range(1, n + 1):
        enc_date = daterange(date(2025, 1, 1), 365, rng)
        diag, diag_desc = rng.choice(DIAGNOSIS_CODES)
        rows.append({
            "encounter_id": f"ENC-{i:07d}",
            "patient_id_synthetic": f"PAT-{rng.randint(1, max(50, n // 3)):06d}",
            "provider_id": rng.choice(provider_ids),
            "encounter_date": enc_date.isoformat(),
            "encounter_type": rng.choice(ENCOUNTER_TYPES),
            "diagnosis_code": diag,
            "diagnosis_description": diag_desc,
            "length_of_stay_days": rng.choice([0, 0, 0, 1, 2, 3, 5, 8]),
        })
    # Inject ~1% null provider_id (DQ failure -> quarantine in silver)
    for row in rng.sample(rows, k=max(1, n // 100)):
        row["provider_id"] = ""
    # Inject exact duplicates
    rows.extend([dict(r) for r in rows[: max(1, n // 200)]])
    return rows


def generate_claims(encounters: list[dict], rng: random.Random) -> list[dict]:
    rows = []
    for idx, enc in enumerate(encounters, start=1):
        if not enc["provider_id"]:
            continue
        billed = round(rng.uniform(75, 18500), 2)
        status = rng.choices(CLAIM_STATUSES, weights=[0.68, 0.12, 0.10, 0.10])[0]
        if status == "Paid":
            paid = round(billed * rng.uniform(0.55, 0.92), 2)
            denial = ""
        elif status == "PartiallyPaid":
            paid = round(billed * rng.uniform(0.20, 0.54), 2)
            denial = ""
        elif status == "Denied":
            paid = 0.00
            denial = rng.choice([d for d in DENIAL_REASONS if d])
        else:
            paid = 0.00
            denial = ""
        enc_date = date.fromisoformat(enc["encounter_date"])
        submitted = enc_date + timedelta(days=rng.randint(1, 45))
        rows.append({
            "claim_id": f"CLM-{idx:07d}",
            "encounter_id": enc["encounter_id"],
            "provider_id": enc["provider_id"],
            "patient_id_synthetic": enc["patient_id_synthetic"],
            "claim_submitted_date": submitted.isoformat(),
            "claim_status": status,
            "billed_amount": f"{billed:.2f}",
            "paid_amount": f"{paid:.2f}",
            "denial_reason": denial,
            "diagnosis_code": enc["diagnosis_code"],
            "source_system": rng.choice(["claims_platform_a", "claims_platform_b"]),
            "ingest_batch_id": str(uuid.UUID(int=rng.getrandbits(128))),
        })
    # Inject DQ issues for silver to catch:
    if rows:
        # Invalid status code
        for row in rng.sample(rows, k=min(5, len(rows))):
            row["claim_status"] = "UNKNOWN_X"
        # Negative paid amount
        for row in rng.sample(rows, k=min(3, len(rows))):
            row["paid_amount"] = "-25.00"
        # Paid > billed
        for row in rng.sample(rows, k=min(3, len(rows))):
            row["paid_amount"] = "99999.99"
        # Duplicate claim_id (exact dup + conflicting dup)
        rows.append(dict(rows[0]))
        conflict = dict(rows[1])
        conflict["paid_amount"] = "1.00"
        rows.append(conflict)
    rng.shuffle(rows)
    return rows


def write_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {len(rows):,} rows -> {path}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic healthcare CSVs (no PHI).")
    parser.add_argument("--output-dir", default="sample-data", help="Directory for CSV output")
    parser.add_argument("--providers", type=int, default=120)
    parser.add_argument("--encounters", type=int, default=8000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    rng = random.Random(args.seed)
    out = Path(args.output_dir)
    out.mkdir(parents=True, exist_ok=True)

    providers = generate_providers(args.providers, rng)
    encounters = generate_encounters(args.encounters, providers, rng)
    claims = generate_claims(encounters, rng)

    write_csv(out / "providers.csv", providers)
    write_csv(out / "encounters.csv", encounters)
    write_csv(out / "claims.csv", claims)
    print("Done. Synthetic only — no real PHI.")


if __name__ == "__main__":
    main()
