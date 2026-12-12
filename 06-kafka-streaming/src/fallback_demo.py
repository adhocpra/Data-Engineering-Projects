"""Pure-Python fallback demo: the streaming logic without Kafka or Spark.

When Docker/Kafka/Spark are unavailable, this script replays the exact same
event stream through the same transformation rules the Spark job implements:

* parse + validate with the shared contract (``event_schema.validate_event``)
* route malformed payloads to a dead-letter output with reason codes
* deduplicate by ``event_id`` — stateful dedup inside the watermark window,
  plus an idempotent merge keyed on ``event_id`` so a duplicate that arrives
  after its dedup state has expired still cannot double-count
* advance a 10-minute watermark on event time; events arriving behind the
  watermark are kept in silver flagged ``is_late_beyond_watermark`` (audit
  trail) but excluded from the gold hourly aggregation, mirroring how a
  watermark bounds stateful aggregation in Structured Streaming
* accept schema v1 and v2 side by side (v2 fields null-filled for v1)
* build the gold table: events per type per hour

Run:  python3 src/fallback_demo.py
Outputs land in ``outputs/fallback/`` and a metrics summary is printed.
"""

from __future__ import annotations

import json
import os
import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from event_generator import generate_batches  # noqa: E402
from event_schema import parse_timestamp, validate_event  # noqa: E402

WATERMARK_DELAY = timedelta(minutes=10)
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUTPUT_DIR = os.path.join(PROJECT_ROOT, "outputs", "fallback")


class StreamProcessor:
    """Stateful micro-batch processor mirroring the Spark streaming job."""

    def __init__(self, watermark_delay: timedelta = WATERMARK_DELAY):
        self.watermark_delay = watermark_delay
        self.max_event_time_seen = None
        # Stateful dedup window: event_id -> event_time. Entries older than
        # the watermark are pruned, exactly as Spark prunes dedup state.
        self.dedup_state = {}
        # Idempotent merge target (the "silver table"): event_id -> row.
        # Keyed merge is what makes replay safe after state expiry.
        self.silver = {}
        self.bronze = []
        self.dlq = []
        self.stats = Counter()
        self.dlq_by_reason = Counter()

    @property
    def watermark(self):
        if self.max_event_time_seen is None:
            return None
        return self.max_event_time_seen - self.watermark_delay

    def process_batch(self, batch_id: int, payloads) -> None:
        # The watermark is snapshotted at the start of the micro-batch and
        # only advances between batches — the same trigger-boundary behavior
        # as Spark Structured Streaming. Events inside one batch are never
        # made "late" by other events in the same batch.
        batch_watermark = self.watermark
        for offset, payload in enumerate(payloads):
            self.stats["raw_deliveries"] += 1
            self.bronze.append(
                {
                    "batch_id": batch_id,
                    "offset": offset,
                    "raw_payload": payload,
                    "ingested_at": datetime.now(timezone.utc).isoformat(),
                }
            )

            event, reason_code, reason_detail = validate_event(payload)
            if event is None:
                self.stats["dlq_routed"] += 1
                self.dlq_by_reason[reason_code] += 1
                self.dlq.append(
                    {
                        "batch_id": batch_id,
                        "offset": offset,
                        "raw_payload": payload,
                        "reason_code": reason_code,
                        "reason_detail": reason_detail,
                    }
                )
                continue

            event_ts = parse_timestamp(event["event_timestamp"])
            is_late_beyond = (
                batch_watermark is not None and event_ts < batch_watermark
            )

            # --- dedup layer 1: stateful window ---------------------------
            if event["event_id"] in self.dedup_state:
                self.stats["duplicates_dropped_stateful"] += 1
                continue
            # --- dedup layer 2: idempotent merge --------------------------
            if event["event_id"] in self.silver:
                self.stats["duplicates_dropped_merge"] += 1
                continue

            self.dedup_state[event["event_id"]] = event_ts
            if self.max_event_time_seen is None or event_ts > self.max_event_time_seen:
                self.max_event_time_seen = event_ts

            row = dict(event)
            row["batch_id"] = batch_id
            row["is_late_beyond_watermark"] = is_late_beyond
            row["event_date"] = event_ts.date().isoformat()
            self.silver[event["event_id"]] = row
            self.stats["silver_rows"] += 1
            self.stats[f"schema_v{event['schema_version']}_silver_rows"] += 1
            if is_late_beyond:
                self.stats["late_beyond_watermark_kept_in_silver"] += 1

        # Prune dedup state the watermark has passed (Spark does the same).
        current_watermark = self.watermark
        if current_watermark is not None:
            expired = [
                eid for eid, ts in self.dedup_state.items() if ts < current_watermark
            ]
            for eid in expired:
                del self.dedup_state[eid]
            self.stats["dedup_state_entries_pruned"] += len(expired)

    def gold_hourly(self):
        """Events per type per hour; beyond-watermark rows excluded."""
        buckets = defaultdict(lambda: {"event_count": 0, "total_amount_usd": 0.0})
        for row in self.silver.values():
            if row["is_late_beyond_watermark"]:
                continue
            event_ts = parse_timestamp(row["event_timestamp"])
            hour = event_ts.replace(minute=0, second=0, microsecond=0)
            key = (hour.isoformat().replace("+00:00", "Z"), row["event_type"])
            buckets[key]["event_count"] += 1
            buckets[key]["total_amount_usd"] += row["amount_usd"] or 0.0
        gold = []
        for (hour, event_type), values in sorted(buckets.items()):
            gold.append(
                {
                    "event_hour": hour,
                    "event_type": event_type,
                    "event_count": values["event_count"],
                    "total_amount_usd": round(values["total_amount_usd"], 2),
                }
            )
        return gold


def _write_jsonl(path, rows):
    with open(path, "w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, sort_keys=True) + "\n")


def main() -> int:
    batches, truth = generate_batches(num_batches=6, events_per_batch=100, seed=42)
    processor = StreamProcessor()
    for batch_id, payloads in enumerate(batches, start=1):
        processor.process_batch(batch_id, payloads)
        print(
            f"batch {batch_id}: delivered={len(payloads)} "
            f"silver_total={processor.stats['silver_rows']} "
            f"dlq_total={processor.stats['dlq_routed']} "
            f"watermark={processor.watermark}"
        )

    gold = processor.gold_hourly()
    stats = dict(processor.stats)
    duplicates_dropped = (
        stats.get("duplicates_dropped_stateful", 0)
        + stats.get("duplicates_dropped_merge", 0)
    )

    # --- self-checks against the generator's ground truth ------------------
    checks = {
        "bronze_equals_raw_deliveries": len(processor.bronze) == truth["raw_deliveries"],
        "dlq_equals_planted_malformed": stats.get("dlq_routed", 0) == truth["planted_malformed"],
        "all_duplicates_dropped": duplicates_dropped == truth["planted_duplicates"],
        "silver_plus_dlq_plus_dupes_equals_raw": (
            stats.get("silver_rows", 0) + stats.get("dlq_routed", 0) + duplicates_dropped
            == truth["raw_deliveries"]
        ),
        "silver_event_ids_unique": len(processor.silver) == stats.get("silver_rows", 0),
        "gold_excludes_beyond_watermark": (
            sum(g["event_count"] for g in gold)
            == stats.get("silver_rows", 0)
            - stats.get("late_beyond_watermark_kept_in_silver", 0)
        ),
        "schema_v2_present_in_silver": stats.get("schema_v2_silver_rows", 0) > 0,
    }

    metrics = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "mode": "pure-python fallback (no Kafka/Spark/Docker)",
        "watermark_delay_minutes": int(WATERMARK_DELAY.total_seconds() // 60),
        "ground_truth_planted": truth,
        "processor_stats": stats,
        "duplicates_dropped_total": duplicates_dropped,
        "dlq_by_reason": dict(processor.dlq_by_reason),
        "gold_rows": len(gold),
        "gold_total_events": sum(g["event_count"] for g in gold),
        "final_watermark": (
            processor.watermark.isoformat() if processor.watermark else None
        ),
        "checks": checks,
        "all_checks_passed": all(checks.values()),
    }

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    _write_jsonl(os.path.join(OUTPUT_DIR, "bronze.jsonl"), processor.bronze)
    _write_jsonl(
        os.path.join(OUTPUT_DIR, "silver.jsonl"),
        sorted(processor.silver.values(), key=lambda r: r["event_timestamp"]),
    )
    _write_jsonl(os.path.join(OUTPUT_DIR, "dlq.jsonl"), processor.dlq)
    _write_jsonl(os.path.join(OUTPUT_DIR, "gold_hourly.jsonl"), gold)
    with open(os.path.join(OUTPUT_DIR, "metrics.json"), "w", encoding="utf-8") as handle:
        json.dump(metrics, handle, indent=2, sort_keys=True)

    print("\n=== FALLBACK DEMO SUMMARY ===")
    print(f"raw deliveries (bronze rows) : {len(processor.bronze)}")
    print(f"silver rows (deduped, valid) : {stats.get('silver_rows', 0)}")
    print(f"duplicates dropped           : {duplicates_dropped} "
          f"(stateful={stats.get('duplicates_dropped_stateful', 0)}, "
          f"merge={stats.get('duplicates_dropped_merge', 0)})")
    print(f"dead-letter rows             : {stats.get('dlq_routed', 0)} "
          f"{dict(processor.dlq_by_reason)}")
    print(f"late beyond watermark        : "
          f"{stats.get('late_beyond_watermark_kept_in_silver', 0)} kept in silver, excluded from gold")
    print(f"schema v1 / v2 silver rows   : "
          f"{stats.get('schema_v1_silver_rows', 0)} / {stats.get('schema_v2_silver_rows', 0)}")
    print(f"gold hourly rows             : {len(gold)} "
          f"(events counted: {metrics['gold_total_events']})")
    print(f"final watermark              : {metrics['final_watermark']}")
    for name, passed in checks.items():
        print(f"check {name}: {'PASS' if passed else 'FAIL'}")
    print(f"outputs written to {OUTPUT_DIR}")
    return 0 if metrics["all_checks_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
