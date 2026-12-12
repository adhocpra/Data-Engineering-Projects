"""Deterministic synthetic claim-status event generator.

Produces micro-batches of raw JSON payloads (strings, exactly as they would
arrive from Kafka) with deliberately planted streaming pathologies:

* **Duplicates** (~5%): the same ``event_id`` delivered twice — at-least-once
  delivery doing what at-least-once delivery does.
* **Late / out-of-order events**: event times lagging the stream clock by
  2-8 minutes (inside a 10-minute watermark) and a smaller set lagging
  15-40 minutes (beyond the watermark).
* **Malformed records** (~3%): broken JSON, missing ids, bad timestamps,
  negative amounts, unknown event types — one of each reason code.
* **Schema evolution**: micro-batches 1-3 emit schema v1; from batch 4 the
  producer emits v2 (adds ``submission_channel`` and ``denial_reason_code``).

The generator is seeded, so every run plants exactly the same anomalies and
the fallback demo's metrics are reproducible. It also returns a ground-truth
tally of what it planted, which the demo checks its own output against.

All identifiers are synthetic tokens. No real PHI.
"""

from __future__ import annotations

import json
import random
import uuid
from datetime import datetime, timedelta, timezone

from event_schema import (
    DENIAL_REASON_CODES,
    EVENT_TYPES,
    SOURCE_SYSTEMS,
    SUBMISSION_CHANNELS,
)

STREAM_START = datetime(2026, 12, 11, 9, 0, 0, tzinfo=timezone.utc)
BATCH_SPAN_MINUTES = 15          # each micro-batch advances the stream clock
SCHEMA_V2_FROM_BATCH = 4         # 1-based batch index where v2 appears
DUPLICATE_RATE = 0.05
MALFORMED_RATE = 0.03
LATE_WITHIN_RATE = 0.06          # 2-8 min late: inside the 10-min watermark
LATE_BEYOND_RATE = 0.03          # 15-40 min late: beyond the watermark

MALFORMED_KINDS = (
    "broken_json",
    "missing_event_id",
    "missing_claim_id",
    "bad_timestamp",
    "negative_amount",
    "unknown_event_type",
)


def _iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _base_event(rng: random.Random, event_ts: datetime, schema_version: int) -> dict:
    event_type = rng.choices(
        EVENT_TYPES, weights=[35, 15, 20, 20, 10], k=1
    )[0]
    event = {
        "event_id": str(uuid.UUID(int=rng.getrandbits(128))),
        "claim_id": f"CLM-{rng.randint(100000, 999999)}",
        "member_id": f"MBR-{rng.randint(10000, 99999)}",
        "provider_id": f"PRV-{rng.randint(1000, 9999)}",
        "event_type": event_type,
        "event_timestamp": _iso(event_ts),
        "source_system": rng.choice(SOURCE_SYSTEMS),
        "amount_usd": round(rng.uniform(25.0, 4800.0), 2),
        "schema_version": schema_version,
    }
    if schema_version >= 2:
        event["submission_channel"] = rng.choice(SUBMISSION_CHANNELS)
        event["denial_reason_code"] = (
            rng.choice(DENIAL_REASON_CODES) if event_type == "CLAIM_DENIED" else None
        )
    return event


def _malformed_payload(rng: random.Random, kind: str, event_ts: datetime) -> str:
    event = _base_event(rng, event_ts, schema_version=1)
    if kind == "broken_json":
        return json.dumps(event)[:40] + "###not-json"
    if kind == "missing_event_id":
        event.pop("event_id")
    elif kind == "missing_claim_id":
        event.pop("claim_id")
    elif kind == "bad_timestamp":
        event["event_timestamp"] = "12/11/2026 9:41 AM"
    elif kind == "negative_amount":
        event["amount_usd"] = -round(rng.uniform(1.0, 500.0), 2)
    elif kind == "unknown_event_type":
        event["event_type"] = "CLAIM_ESCALATED_TO_MANAGER"
    return json.dumps(event)


def generate_batches(num_batches: int = 6, events_per_batch: int = 100, seed: int = 42):
    """Generate ``num_batches`` micro-batches of raw JSON payload strings.

    Returns ``(batches, ground_truth)`` where ``batches`` is a list of lists
    of payload strings and ``ground_truth`` tallies the planted anomalies.
    """
    rng = random.Random(seed)
    batches = []
    truth = {
        "raw_deliveries": 0,
        "planted_duplicates": 0,
        "planted_malformed": 0,
        "planted_late_within_watermark": 0,
        "planted_late_beyond_watermark": 0,
        "schema_v1_events": 0,
        "schema_v2_events": 0,
    }
    malformed_cycle = 0

    for batch_index in range(1, num_batches + 1):
        batch_start = STREAM_START + timedelta(minutes=BATCH_SPAN_MINUTES * (batch_index - 1))
        schema_version = 2 if batch_index >= SCHEMA_V2_FROM_BATCH else 1
        payloads = []
        valid_payloads_this_batch = []

        for _ in range(events_per_batch):
            offset_seconds = rng.randint(0, BATCH_SPAN_MINUTES * 60 - 1)
            event_ts = batch_start + timedelta(seconds=offset_seconds)
            roll = rng.random()

            if roll < MALFORMED_RATE:
                kind = MALFORMED_KINDS[malformed_cycle % len(MALFORMED_KINDS)]
                malformed_cycle += 1
                payloads.append(_malformed_payload(rng, kind, event_ts))
                truth["planted_malformed"] += 1
                continue

            if roll < MALFORMED_RATE + LATE_WITHIN_RATE:
                event_ts -= timedelta(minutes=rng.randint(2, 8))
                truth["planted_late_within_watermark"] += 1
            elif roll < MALFORMED_RATE + LATE_WITHIN_RATE + LATE_BEYOND_RATE:
                event_ts -= timedelta(minutes=rng.randint(15, 40))
                truth["planted_late_beyond_watermark"] += 1

            event = _base_event(rng, event_ts, schema_version)
            payload = json.dumps(event)
            payloads.append(payload)
            valid_payloads_this_batch.append(payload)
            truth[f"schema_v{schema_version}_events"] += 1

            if rng.random() < DUPLICATE_RATE:
                # At-least-once redelivery: identical payload, same event_id.
                payloads.append(payload)
                truth["planted_duplicates"] += 1

        # Out-of-order arrival inside the batch, as a real topic would deliver.
        rng.shuffle(payloads)
        truth["raw_deliveries"] += len(payloads)
        batches.append(payloads)

    return batches, truth
