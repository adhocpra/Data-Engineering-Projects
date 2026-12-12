#!/usr/bin/env python3
"""
Synthetic healthcare claims data generator for the Snowflake medallion project.

Generates deterministic, PHI-free synthetic data:
  - members.csv          (500 members)
  - providers.csv        (80 providers)
  - claims.csv           (~5,000 claims, initial load; includes intentional
                          data-quality issues: duplicate claim IDs, a few
                          null member IDs, negative amounts, future dates)
  - claims_batch2.csv    (~400 claims, incremental batch for the
                          stream + task demo)
  - claim_events.json    (~2,000 newline-delimited JSON events for the
                          VARIANT / semi-structured demo)

Standard library only. Run:  python3 generate_data.py
Output files are written next to this script.
"""

import csv
import json
import random
from datetime import date, timedelta
from pathlib import Path

SEED = 42
random.seed(SEED)

OUT = Path(__file__).resolve().parent

FIRST_NAMES = [
    "Ava", "Liam", "Maya", "Noah", "Zoe", "Ethan", "Ruby", "Owen", "Ivy",
    "Leo", "Nora", "Eli", "Mila", "Amos", "Lena", "Ezra", "Tara", "Hugo",
    "Priya", "Kiran", "Sana", "Ravi", "Anita", "Deepak", "Meera", "Arjun",
]
LAST_NAMES = [
    "Sharma", "Patel", "Johnson", "Garcia", "Kim", "Nguyen", "Brown",
    "Miller", "Davis", "Wilson", "Moore", "Taylor", "Anderson", "Thomas",
    "Jackson", "White", "Harris", "Martin", "Lee", "Walker",
]
STATES = ["OK", "TX", "KS", "CO", "AZ", "NM", "AR", "MO"]
PLANS = ["PPO", "HMO", "EPO", "HDHP"]
SPECIALTIES = [
    "Primary Care", "Cardiology", "Orthopedics", "Pediatrics", "Radiology",
    "Dermatology", "Neurology", "Oncology", "Physical Therapy", "Dentistry",
]
DIAGNOSES = [
    ("J06.9", "Acute upper respiratory infection"),
    ("I10", "Essential hypertension"),
    ("E11.9", "Type 2 diabetes mellitus"),
    ("M54.5", "Low back pain"),
    ("K21.9", "Gastro-esophageal reflux"),
    ("J45.909", "Asthma"),
    ("S83.511A", "Sprain of anterior cruciate ligament"),
    ("Z00.00", "General adult medical examination"),
    ("F41.9", "Anxiety disorder"),
    ("L30.9", "Dermatitis"),
]
PROCEDURES = [
    ("99213", "Office visit, established patient"),
    ("93000", "Electrocardiogram"),
    ("71046", "Chest X-ray, 2 views"),
    ("80053", "Comprehensive metabolic panel"),
    ("97110", "Therapeutic exercise"),
    ("70551", "MRI brain"),
    ("36415", "Venipuncture"),
    ("90471", "Immunization administration"),
]
CLAIM_STATUSES = ["PAID", "PAID", "PAID", "PENDING", "DENIED", "PAID"]
EVENT_TYPES = ["SUBMITTED", "ADJUDICATED", "PAID", "DENIED", "APPEALED"]


def rand_date(start: date, end: date) -> date:
    delta = (end - start).days
    return start + timedelta(days=random.randint(0, delta))


def write_csv(path: Path, header, rows):
    with path.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        writer.writerows(rows)
    print(f"wrote {path.name}: {len(rows)} rows")


def main():
    start = date(2025, 1, 1)
    end = date(2025, 12, 15)

    # ---- members -------------------------------------------------------
    members = []
    for i in range(1, 501):
        members.append([
            f"M{i:05d}",
            random.choice(FIRST_NAMES),
            random.choice(LAST_NAMES),
            rand_date(date(1950, 1, 1), date(2010, 12, 31)).isoformat(),
            random.choice(["F", "M"]),
            random.choice(STATES),
            random.choice(PLANS),
            rand_date(date(2023, 1, 1), date(2025, 6, 1)).isoformat(),
        ])
    write_csv(
        OUT / "members.csv",
        ["member_id", "first_name", "last_name", "date_of_birth", "gender",
         "state", "plan_type", "enrollment_date"],
        members,
    )

    # ---- providers -----------------------------------------------------
    providers = []
    for i in range(1, 81):
        providers.append([
            f"P{i:04d}",
            f"{random.choice(LAST_NAMES)} {random.choice(SPECIALTIES)} Clinic",
            random.choice(SPECIALTIES),
            random.choice(STATES),
            "Y" if random.random() < 0.85 else "N",
        ])
    write_csv(
        OUT / "providers.csv",
        ["provider_id", "provider_name", "specialty", "state", "in_network"],
        providers,
    )

    member_ids = [m[0] for m in members]
    provider_ids = [p[0] for p in providers]

    # ---- claims (initial load, with intentional quality issues) --------
    def make_claim(cid: int, svc_start: date, svc_end: date):
        dx_code, dx_desc = random.choice(DIAGNOSES)
        px_code, px_desc = random.choice(PROCEDURES)
        billed = round(random.uniform(45, 4200), 2)
        allowed = round(billed * random.uniform(0.55, 0.92), 2)
        status = random.choice(CLAIM_STATUSES)
        paid = round(allowed * random.uniform(0.7, 1.0), 2) if status == "PAID" else 0.0
        return [
            f"C{cid:07d}",
            random.choice(member_ids),
            random.choice(provider_ids),
            rand_date(svc_start, svc_end).isoformat(),
            dx_code, dx_desc, px_code, px_desc,
            billed, allowed, paid, status,
            rand_date(svc_start, svc_end).isoformat(),
        ]

    claims = [make_claim(i, start, end) for i in range(1, 5001)]

    # Intentional data-quality issues (documented; the DQ checks must catch them)
    claims += [claims[10], claims[25], claims[100]]          # 3 exact duplicates
    claims[50][1] = ""                                        # null member_id
    claims[51][1] = ""                                        # null member_id
    claims[60][8] = -120.00                                   # negative billed amount
    claims[61][10] = 99999.99                                 # paid > billed anomaly
    claims[70][3] = "2027-03-01"                              # future service date
    claims[80][2] = "P9999"                                   # orphan provider_id

    write_csv(
        OUT / "claims.csv",
        ["claim_id", "member_id", "provider_id", "service_date",
         "diagnosis_code", "diagnosis_desc", "procedure_code",
         "procedure_desc", "billed_amount", "allowed_amount", "paid_amount",
         "claim_status", "received_date"],
        claims,
    )

    # ---- claims batch 2 (incremental load for stream + task demo) ------
    batch2 = [make_claim(100000 + i, date(2025, 12, 16), date(2025, 12, 31))
              for i in range(1, 401)]
    write_csv(
        OUT / "claims_batch2.csv",
        ["claim_id", "member_id", "provider_id", "service_date",
         "diagnosis_code", "diagnosis_desc", "procedure_code",
         "procedure_desc", "billed_amount", "allowed_amount", "paid_amount",
         "claim_status", "received_date"],
        batch2,
    )

    # ---- claim events (semi-structured JSON for the VARIANT demo) ------
    events_path = OUT / "claim_events.json"
    with events_path.open("w") as f:
        for i in range(1, 2001):
            claim = random.choice(claims[:5000])
            event = {
                "event_id": f"E{i:06d}",
                "claim_id": claim[0],
                "event_type": random.choice(EVENT_TYPES),
                "event_ts": f"{rand_date(start, end).isoformat()}T"
                            f"{random.randint(0, 23):02d}:"
                            f"{random.randint(0, 59):02d}:00Z",
                "source_system": random.choice(["clearinghouse_a",
                                                "clearinghouse_b",
                                                "provider_portal"]),
                "payload": {
                    "channel": random.choice(["EDI_837", "PORTAL", "FAX"]),
                    "priority": random.choice(["normal", "high", "low"]),
                    "notes": random.choice(["", "expedited", "manual review",
                                            "missing attachment"]),
                },
            }
            f.write(json.dumps(event) + "\n")
    print("wrote claim_events.json: 2000 rows")

    print("\nDone. Synthetic data only — no real PHI.")


if __name__ == "__main__":
    main()
