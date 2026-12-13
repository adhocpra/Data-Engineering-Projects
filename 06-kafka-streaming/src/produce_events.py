"""Kafka producer for the synthetic claim-status event stream.

Modes
-----
Kafka (default):  publish generated micro-batches to the raw topic.
    python3 src/produce_events.py --bootstrap localhost:9092 --rate 20

File:             write the same payloads to a JSONL file instead (no Kafka
                  needed — useful for inspecting the stream or feeding the
                  fallback demo with a fixed input).
    python3 src/produce_events.py --file outputs/events.jsonl

Producer settings that matter (and why):
* ``acks=all`` — a send is only acknowledged once the broker has it.
  (kafka-python has no idempotent-producer support, so a producer retry can
  in principle duplicate at the broker; that is fine here — downstream
  duplicates are planted deliberately to prove consumer-side dedup, because
  in real systems duplicates also arrive from upstream replays and
  reprocessing, not just producer retries.)
* key = ``claim_id`` — all events for one claim land on one partition, so
  per-claim ordering is preserved while different claims parallelize.
* small linger + batching — throughput without hurting demo latency.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from event_generator import generate_batches  # noqa: E402

RAW_TOPIC = "claim-status-events-raw"


def key_for(payload: str) -> bytes:
    """Partition key: claim_id when parseable, else a fixed key for junk."""
    try:
        parsed = json.loads(payload)
        claim_id = parsed.get("claim_id")
        if claim_id:
            return str(claim_id).encode("utf-8")
    except (json.JSONDecodeError, AttributeError):
        pass
    return b"unkeyed-malformed"


def produce_to_kafka(bootstrap: str, topic: str, batches, rate_per_sec: float,
                     batch_id_start: int = 1) -> int:
    from kafka import KafkaProducer  # imported lazily: file mode needs no client

    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        acks="all",
        retries=5,
        linger_ms=50,
        batch_size=16384,
    )
    sent = 0
    delay = 1.0 / rate_per_sec if rate_per_sec > 0 else 0.0
    try:
        for batch_id, payloads in enumerate(batches, start=batch_id_start):
            for payload in payloads:
                # batch headers let the consumer reconstruct micro-batch
                # boundaries (watermark snapshots) across partitions
                producer.send(
                    topic,
                    key=key_for(payload),
                    value=payload.encode("utf-8"),
                    headers=[
                        ("batch_id", str(batch_id).encode("utf-8")),
                        ("batch_size", str(len(payloads)).encode("utf-8")),
                    ],
                )
                sent += 1
                if delay:
                    time.sleep(delay)
            producer.flush()
            print(f"batch {batch_id}: published {len(payloads)} messages (total {sent})")
    finally:
        producer.close()
    return sent


def produce_to_file(path: str, batches) -> int:
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    sent = 0
    with open(path, "w", encoding="utf-8") as handle:
        for payloads in batches:
            for payload in payloads:
                handle.write(payload + "\n")
                sent += 1
    print(f"wrote {sent} payloads to {path}")
    return sent


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default=RAW_TOPIC)
    parser.add_argument("--batches", type=int, default=6)
    parser.add_argument("--events-per-batch", type=int, default=100)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--rate", type=float, default=20.0, help="messages/sec (Kafka mode)")
    parser.add_argument("--batch-id-start", type=int, default=1,
                        help="first batch_id header value (use 7 when replaying "
                             "the same seed against a running consumer)")
    parser.add_argument("--file", default=None, help="write JSONL to this path instead of Kafka")
    args = parser.parse_args()

    batches, truth = generate_batches(
        num_batches=args.batches, events_per_batch=args.events_per_batch, seed=args.seed
    )
    print(f"generated stream; planted anomalies: {truth}")
    if args.file:
        produce_to_file(args.file, batches)
    else:
        produce_to_kafka(args.bootstrap, args.topic, batches, args.rate,
                         batch_id_start=args.batch_id_start)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
