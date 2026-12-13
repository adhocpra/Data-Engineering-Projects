"""Kafka consumer: raw topic -> bronze / DLQ / silver / gold, in Python.

This is the transport-real counterpart to ``fallback_demo.py``: messages are
consumed from an actual Kafka broker (consumer group, committed offsets,
3 partitions, keyed by claim_id), then run through the exact same
``StreamProcessor`` rules the Spark job implements — validation with reason
codes, dedup on ``event_id`` (stateful window + idempotent merge target),
10-minute event-time watermark, schema v1/v2 side by side, hourly gold.

Micro-batches: the producer stamps each message with ``batch_id`` /
``batch_size`` headers. The consumer buffers by batch_id and processes a
batch once all of its messages have arrived, so the watermark snapshots at
micro-batch boundaries exactly as it does under a Structured Streaming
trigger. Messages without batch headers are processed per poll.

Rejected records are republished to the DLQ topic with ``reason_code`` /
``reason_detail`` headers, and every count is reconciled at the end:
consumed = silver + DLQ + duplicates removed. Replaying the producer with
the same seed against a running consumer is the idempotence proof: bronze
and DLQ grow, silver does not move.

Run (broker on localhost:9092, topics created):
    python3 src/kafka_consumer.py --bootstrap localhost:9092 \
        --max-messages 625 --out-dir outputs/kafka-run
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections import Counter, defaultdict

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from fallback_demo import StreamProcessor  # noqa: E402

RAW_TOPIC = "claim-status-events-raw"
DLQ_TOPIC = "claim-status-events-dlq"


def _header(message, name):
    for key, value in message.headers or []:
        if key == name and value is not None:
            return value.decode("utf-8")
    return None


def consume(bootstrap, topic, dlq_topic, group_id, max_messages, idle_timeout_ms):
    from kafka import KafkaConsumer, KafkaProducer, TopicPartition

    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap,
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        consumer_timeout_ms=idle_timeout_ms,
    )
    partitions = consumer.partitions_for_topic(topic)
    if not partitions:
        raise SystemExit(f"topic {topic!r} not found on {bootstrap}")
    consumer.assign([TopicPartition(topic, p) for p in sorted(partitions)])
    consumer.seek_to_beginning()

    dlq_producer = KafkaProducer(bootstrap_servers=bootstrap, acks="all")

    processor = StreamProcessor()
    pending = defaultdict(list)       # batch_id -> [(partition, offset, payload)]
    batch_sizes = {}                   # batch_id -> expected message count
    next_batch = 1
    consumed = 0
    per_partition = Counter()
    dlq_published = 0

    def process(batch_id, records):
        nonlocal dlq_published
        dlq_before = len(processor.dlq)
        processor.process_batch(batch_id, [payload for _, _, payload in records])
        for row in processor.dlq[dlq_before:]:
            dlq_producer.send(
                dlq_topic,
                value=row["raw_payload"].encode("utf-8"),
                headers=[
                    ("reason_code", row["reason_code"].encode("utf-8")),
                    ("reason_detail", row["reason_detail"].encode("utf-8")),
                ],
            )
            dlq_published += 1
        dlq_producer.flush()
        print(
            f"batch {batch_id}: consumed={len(records)} "
            f"silver_total={processor.stats['silver_rows']} "
            f"dlq_total={processor.stats['dlq_routed']} "
            f"watermark={processor.watermark}"
        )

    try:
        for message in consumer:
            payload = message.value.decode("utf-8")
            consumed += 1
            per_partition[message.partition] += 1
            batch_id = _header(message, "batch_id")
            batch_size = _header(message, "batch_size")
            if batch_id is None:
                process(next_batch, [(message.partition, message.offset, payload)])
                next_batch += 1
            else:
                batch_id = int(batch_id)
                batch_sizes[batch_id] = int(batch_size)
                pending[batch_id].append((message.partition, message.offset, payload))
                # Process every complete batch, in batch order.
                while (
                    next_batch in pending
                    and len(pending[next_batch]) >= batch_sizes[next_batch]
                ):
                    process(next_batch, pending.pop(next_batch))
                    next_batch += 1
            if max_messages and consumed >= max_messages:
                break
    finally:
        # Flush any complete-but-unprocessed batches, then commit offsets.
        while next_batch in pending and len(pending[next_batch]) >= batch_sizes.get(
            next_batch, 0
        ):
            process(next_batch, pending.pop(next_batch))
            next_batch += 1
        consumer.commit()
        consumer.close()
        dlq_producer.close()

    leftover = sum(len(records) for records in pending.values())
    if leftover:
        print(f"WARNING: {leftover} messages left in incomplete batches: "
              f"{ {k: len(v) for k, v in pending.items()} }")
    return processor, consumed, dict(per_partition), dlq_published


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default=RAW_TOPIC)
    parser.add_argument("--dlq-topic", default=DLQ_TOPIC)
    parser.add_argument("--group-id", default="claim-events-consumer")
    parser.add_argument("--max-messages", type=int, default=0,
                        help="stop after N messages (0 = until idle timeout)")
    parser.add_argument("--idle-timeout-ms", type=int, default=15000)
    parser.add_argument("--out-dir", default=None,
                        help="write metrics.json + silver/dlq/gold JSONL here")
    parser.add_argument("--broker-label", default="Apache Kafka",
                        help="broker name/version recorded in metrics.json")
    args = parser.parse_args()

    processor, consumed, per_partition, dlq_published = consume(
        args.bootstrap, args.topic, args.dlq_topic, args.group_id,
        args.max_messages, args.idle_timeout_ms,
    )

    stats = dict(processor.stats)
    duplicates = (
        stats.get("duplicates_dropped_stateful", 0)
        + stats.get("duplicates_dropped_merge", 0)
    )
    gold = processor.gold_hourly()
    silver_rows = stats.get("silver_rows", 0)
    dlq_rows = stats.get("dlq_routed", 0)
    reconciled = silver_rows + dlq_rows + duplicates == consumed
    unique_ids = len(processor.silver)

    metrics = {
        "mode": "real Kafka broker + Python consumer (StreamProcessor rules; "
                "Spark Structured Streaming job not used in this run)",
        "broker": args.broker_label,
        "topic": args.topic,
        "dlq_topic": args.dlq_topic,
        "consumed": consumed,
        "consumed_per_partition": {str(k): v for k, v in sorted(per_partition.items())},
        "bronze_rows": len(processor.bronze),
        "silver_rows": silver_rows,
        "silver_unique_event_ids": unique_ids,
        "duplicates_removed": duplicates,
        "duplicates_stateful": stats.get("duplicates_dropped_stateful", 0),
        "duplicates_merge": stats.get("duplicates_dropped_merge", 0),
        "dlq_rows": dlq_rows,
        "dlq_by_reason": dict(processor.dlq_by_reason),
        "dlq_published_to_topic": dlq_published,
        "late_beyond_watermark": stats.get("late_beyond_watermark_kept_in_silver", 0),
        "schema_v1_silver_rows": stats.get("schema_v1_silver_rows", 0),
        "schema_v2_silver_rows": stats.get("schema_v2_silver_rows", 0),
        "gold_rows": len(gold),
        "gold_total_events": sum(g["event_count"] for g in gold),
        "final_watermark": (
            processor.watermark.isoformat() if processor.watermark else None
        ),
        "reconciliation": (
            f"{silver_rows} silver + {dlq_rows} DLQ + {duplicates} duplicates "
            f"= {silver_rows + dlq_rows + duplicates} vs {consumed} consumed"
        ),
        "reconciled": reconciled,
    }

    print("\n=== KAFKA CONSUMER SUMMARY ===")
    print(f"consumed from {args.topic} : {consumed} "
          f"(per partition {metrics['consumed_per_partition']})")
    print(f"bronze rows                  : {len(processor.bronze)}")
    print(f"silver rows (unique ids)     : {silver_rows} ({unique_ids})")
    print(f"duplicates removed           : {duplicates} "
          f"(stateful={metrics['duplicates_stateful']}, "
          f"merge={metrics['duplicates_merge']})")
    print(f"dead-letter rows             : {dlq_rows} {metrics['dlq_by_reason']}")
    print(f"DLQ published to {args.dlq_topic}: {dlq_published}")
    print(f"late beyond watermark        : {metrics['late_beyond_watermark']} "
          "kept in silver, excluded from gold")
    print(f"schema v1 / v2 silver rows   : {metrics['schema_v1_silver_rows']} / "
          f"{metrics['schema_v2_silver_rows']}")
    print(f"gold hourly rows             : {len(gold)} "
          f"(events counted: {metrics['gold_total_events']})")
    print(f"reconciliation               : {metrics['reconciliation']} "
          f"-> {'OK' if reconciled else 'MISMATCH'}")

    if args.out_dir:
        os.makedirs(args.out_dir, exist_ok=True)
        with open(os.path.join(args.out_dir, "metrics.json"), "w",
                  encoding="utf-8") as handle:
            json.dump(metrics, handle, indent=2, sort_keys=True)
        for name, rows in (
            ("silver.jsonl",
             sorted(processor.silver.values(), key=lambda r: r["event_timestamp"])),
            ("dlq.jsonl", processor.dlq),
            ("gold_hourly.jsonl", gold),
        ):
            with open(os.path.join(args.out_dir, name), "w",
                      encoding="utf-8") as handle:
                for row in rows:
                    handle.write(json.dumps(row, sort_keys=True) + "\n")
        print(f"outputs written to {args.out_dir}")

    return 0 if reconciled and unique_ids == silver_rows else 1


if __name__ == "__main__":
    raise SystemExit(main())
