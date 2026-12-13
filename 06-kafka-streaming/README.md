# Real-Time Claim Events — Kafka + Spark Structured Streaming

**Pravat Adhikari** · Data Engineer · [github.com/adhocpra](https://github.com/adhocpra)

A streaming medallion pipeline for synthetic healthcare claim-status events:
a Python producer publishes events to Kafka, a Spark Structured Streaming
job lands them into Delta Lake bronze/silver tables with deduplication,
watermark-based late-data handling, and a dead-letter path for malformed
records, and a gold job aggregates events per type per hour.

All data is synthetic — member and provider IDs are generated tokens. No
real PHI exists anywhere in this project.

## Why I built this

My production work (Capital One, Kaiser Permanente) is batch: PySpark and
Delta Lake medallion pipelines on Databricks, dbt models, Airflow
orchestration. Streaming is the gap. This project closes it with the same
engineering habits I use in batch — explicit schemas, validation gates at
ingest, idempotent loads, and reconciliation counts that have to tie out —
applied to an event stream that misbehaves on purpose: duplicate
deliveries, late and out-of-order events, malformed payloads, and a schema
that changes mid-stream.

## Architecture

```mermaid
flowchart LR
    P[Python producer<br/>synthetic claim events<br/>dupes · late · malformed · v1→v2] -->|key = claim_id| K[(Kafka raw topic<br/>3 partitions)]
    K --> S[Spark Structured Streaming<br/>explicit schema · PERMISSIVE parse<br/>validate + reason codes]
    S --> B[(Bronze Delta<br/>every delivery, raw)]
    S --> D[(Dead-letter Delta<br/>+ optional Kafka DLQ topic)]
    S --> SV[(Silver Delta<br/>MERGE on event_id<br/>late events flagged)]
    SV --> G[(Gold Delta<br/>events per type per hour<br/>watermark-bounded)]
```

| Layer | Table | What lands there |
|---|---|---|
| Bronze | `bronze_claim_events` | Every Kafka delivery exactly as received, with topic/partition/offset metadata. The replay source of truth. |
| Dead letter | `dlq_claim_events` | Rejected payloads with a machine-readable `reason_code` (`INVALID_JSON`, `MISSING_EVENT_ID`, `NEGATIVE_AMOUNT`, …). Optionally republished to the Kafka DLQ topic. |
| Silver | `silver_claim_events` | Valid, deduplicated events. Written by Delta `MERGE` on `event_id`, partitioned by `event_date`. Late arrivals kept and flagged `is_late_beyond_watermark`. |
| Gold | `gold_claim_events_hourly` | Event count and total amount per event type per hour. Beyond-watermark events are excluded — they cannot rewrite a finalized hour. |

## Streaming concepts demonstrated

- **At-least-once in, effectively-once out.** Kafka delivers at least once;
  the producer plants ~5% exact duplicates to prove it. Silver is written
  with an idempotent Delta `MERGE` on `event_id`, so replays, restarts, and
  duplicates arriving long after any dedup state expires still cannot
  double-count. Inside a micro-batch, `dropDuplicates` removes repeats
  before the merge.
- **Watermarking.** Event time is watermarked at 10 minutes (max event time
  seen − 10 min, advanced at micro-batch boundaries). Silver keeps late
  events flagged for audit; the gold aggregation is watermark-bounded
  (`withWatermark` + `dropDuplicatesWithinWatermark` in streaming mode), so
  state stays finite and finalized hours stay final.
- **Dead-letter pattern.** Parsing is PERMISSIVE with corrupt-record
  capture: one bad payload never kills the query. Validation failures route
  to the DLQ with reason codes instead of being dropped silently or
  crashing the stream — the streaming version of the fail-the-load gates I
  use in batch, except the stream keeps flowing and the bad records wait
  for inspection.
- **Schema evolution.** Batches 1–3 emit schema v1; from batch 4 the
  producer emits v2, adding `submission_channel` and `denial_reason_code`.
  The consumer's explicit schema declares the v2 fields nullable, so v1
  events parse with nulls, v2 events populate the new fields, and unknown
  extra fields survive in bronze. No consumer restart, no failed parse.
- **Explicit schema, never inferred.** The `StructType` is built from the
  same contract module (`src/event_schema.py`) that the producer, the
  fallback demo, and the unit tests use — one definition of "valid" for
  every path.
- **Partitioning for ordering where it matters.** The producer keys by
  `claim_id`, so all events for one claim stay in order on one partition
  while different claims parallelize across the topic's 3 partitions.
- **Checkpointing.** Each streaming query has its own checkpoint directory;
  offsets and state survive restarts, and the MERGE makes any reprocessed
  micro-batch harmless.

## How to run

Two paths. The fallback needs nothing but Python 3; the full path needs
Docker (Kafka) and Java 17 (Spark). Step-by-step instructions, expected
outputs, and verification queries are in [RUNBOOK.md](RUNBOOK.md).

**Fallback (no Docker, no Spark — standard library only):**

```bash
python3 src/fallback_demo.py
python3 -m unittest discover -s tests -v
```

**Real-broker path (no Docker, no Spark — the verified run below):**

```bash
# any Kafka-API broker on 127.0.0.1:9092; the verified run used a
# single-node Redpanda binary. Create the topics, then:
pip install kafka-python-ng   # kafka-python 2.0.2 is broken on Python 3.12
python3 src/kafka_consumer.py --bootstrap 127.0.0.1:9092 \
    --max-messages 1250 --out-dir outputs/kafka-run   # terminal 1
python3 src/produce_events.py --bootstrap 127.0.0.1:9092 --rate 500
python3 src/produce_events.py --bootstrap 127.0.0.1:9092 --rate 500 \
    --batch-id-start 7   # replay: silver must not move
```

**Full Kafka + Spark path:**

```bash
docker compose up -d
./scripts/create_topics.sh
pip install -r requirements.txt
python3 src/streaming_job.py --bootstrap localhost:9092   # terminal 1
python3 src/produce_events.py --bootstrap localhost:9092  # terminal 2
python3 src/gold_aggregation.py --lakehouse ./lakehouse   # after events land
```

## Verified run — real broker (2026-12-12)

Producer → broker → consumer, run end to end on 2026-12-12 against a real
Kafka-API broker: **Redpanda v26.2.2**, single node (1 shard, 512M), topics
`claim-status-events-raw` (3 partitions) and `claim-status-events-dlq`
(1 partition), Python producer/consumer (`kafka-python-ng` 2.2.3). The
consumer (`src/kafka_consumer.py`) runs the same validation / dedup /
watermark / DLQ / gold rules as the Spark job via the shared
`StreamProcessor`; micro-batch boundaries are carried in message headers so
the watermark snapshots at batch boundaries across partitions. The stream
was produced **twice** (same seed 42, second pass as batches 7–12) against
the running consumer — the replay is the idempotence proof.

| Check | Result |
|---|---|
| Produced / consumed | 625 + 625 replay = 1,250 (partitions: 428 / 422 / 400; topic high-watermarks match) |
| First pass (625) | 582 silver + 18 DLQ + 25 duplicates — identical to the fallback run |
| Silver after replay | **582 rows, 582 unique `event_id`s — unchanged by the replay** |
| Duplicates removed (total) | 632 (86 caught by the stateful dedup window, 546 by the idempotent merge target) |
| Dead letter | 36 rows (6 each of `INVALID_JSON`, `MISSING_EVENT_ID`, `MISSING_CLAIM_ID`, `INVALID_EVENT_TIMESTAMP`, `NEGATIVE_AMOUNT`, `UNKNOWN_EVENT_TYPE`), republished to the DLQ topic with `reason_code` headers (DLQ topic high-watermark: 36) |
| Late beyond watermark | 20 flagged in silver, excluded from gold |
| Schema mix in silver | 295 v1 + 287 v2 |
| Gold | 13 hourly rows, 562 events counted |
| Reconciliation | 582 silver + 36 DLQ + 632 duplicates = 1,250 consumed ✓ |
| Final watermark | `2026-12-11T10:19:52Z` |

Outputs from this run are committed under `outputs/kafka-run/`
(`metrics.json`, `silver.jsonl`, `dlq.jsonl`, `gold_hourly.jsonl`).

**Honest scope:** the broker, producer, consumer group, partitioning,
headers, and DLQ topic in this run are real. The consumer is Python, not
Spark: `src/streaming_job.py` (Spark Structured Streaming → Delta) is still
code-complete and syntax-verified only, because the run environment had no
Docker/Java headroom for Spark. The counts above prove the streaming
*logic* and the Kafka transport; they do not claim a Spark execution.

## Verified outputs — fallback demo

The numbers below are from an actual local run of the fallback demo
(2026-12-11, seed 42 — deterministic, so anyone can reproduce them). The
fallback replays the identical event stream through the same validation,
dedup, watermark, and aggregation rules as the Spark job; what it does not
exercise is Kafka transport and Spark execution. The Docker/Spark path is
verified by syntax check and unit tests here, and end-to-end on a machine
with Docker per the RUNBOOK — see "Verification status" below.

Stream shape: 6 micro-batches × 100 generated events, with planted
anomalies (25 duplicate deliveries, 18 malformed records, 36 events 2–8
minutes late, 25 events 15–40 minutes late, schema v2 from batch 4).

| Check | Result |
|---|---|
| Raw deliveries → bronze rows | 625 → 625 |
| Silver rows (valid, deduplicated) | 582 |
| Duplicates dropped | 25 of 25 planted (all caught by the dedup window) |
| Dead-letter rows | 18 of 18 planted — 3 each of `INVALID_JSON`, `MISSING_EVENT_ID`, `MISSING_CLAIM_ID`, `INVALID_EVENT_TIMESTAMP`, `NEGATIVE_AMOUNT`, `UNKNOWN_EVENT_TYPE` |
| Schema mix in silver | 295 v1 rows (v2 fields null) + 287 v2 rows (fields populated) |
| Late beyond watermark | 20 events flagged in silver, excluded from gold (5 of the 25 planted laggards arrived before the watermark was established or inside the 10-minute tolerance) |
| Gold | 13 hourly rows, 562 events counted (= 582 silver − 20 beyond-watermark) |
| Reconciliation | 582 silver + 18 DLQ + 25 duplicates = 625 raw ✓ |
| Final watermark | `2026-12-11T10:19:52Z` (max event time − 10 min) |
| Self-checks | 7/7 PASS · unit tests 13/13 PASS |

Gold sample (09:00 hour, the busiest):

| event_hour | event_type | event_count | total_amount_usd |
|---|---|---|---|
| 2026-12-11T09:00:00Z | CLAIM_SUBMITTED | 121 | 302,549.15 |
| 2026-12-11T09:00:00Z | CLAIM_ADJUDICATED | 81 | 209,693.30 |
| 2026-12-11T09:00:00Z | CLAIM_PAID | 72 | 165,238.53 |
| 2026-12-11T09:00:00Z | CLAIM_PENDED | 58 | 154,856.54 |
| 2026-12-11T09:00:00Z | CLAIM_DENIED | 49 | 123,434.95 |

Full outputs from the verified run are committed under
`outputs/fallback/` (`metrics.json`, `bronze.jsonl`, `silver.jsonl`,
`dlq.jsonl`, `gold_hourly.jsonl`).

## Verification status — read this

- **Verified by running here:** the event generator, the shared validation
  contract, the fallback stream processor (dedup, watermark flagging, DLQ
  routing, schema evolution, gold aggregation), the producer's file mode,
  13 unit tests, and — since 2026-12-12 — the full producer → Redpanda
  broker → consumer path including a same-seed replay (see "Verified run —
  real broker" above).
- **Not run here:** Spark. The run environment had no Docker and no
  Java/Spark headroom, so `docker-compose.yml`, `src/streaming_job.py`, and
  `src/gold_aggregation.py` are code-complete and syntax-verified but their
  end-to-end run happens on a machine with Docker Desktop, following
  RUNBOOK.md. The expected outputs in the RUNBOOK are the numbers above —
  the Spark job implements the same rules, so the counts should match; any
  difference is a bug to chase, not a rounding choice.

## Project layout

```
docker-compose.yml          Kafka (KRaft, single broker) + optional Kafka UI
requirements.txt            pyspark, delta-spark, kafka-python
scripts/create_topics.sh    raw (3 partitions) + DLQ (1 partition) topics
src/event_schema.py         the shared contract: fields, reason codes, validation
src/event_generator.py      deterministic synthetic stream with planted anomalies
src/produce_events.py       Kafka producer (acks=all, keyed by claim_id, batch headers)
src/kafka_consumer.py       Kafka consumer: bronze/DLQ/silver/gold + DLQ topic, reconciled
src/streaming_job.py        Structured Streaming: Kafka -> bronze / DLQ / silver Delta
src/gold_aggregation.py     hourly gold aggregation (batch or streaming mode)
src/fallback_demo.py        pure-Python replay of the same logic (no Docker/Spark)
tests/test_streaming_logic.py
outputs/fallback/           committed outputs from the verified fallback run
outputs/kafka-run/          committed outputs from the verified real-broker run
RUNBOOK.md                  exact run + verification steps
INTERVIEW-PREP.md           streaming Q&A grounded in this project
RESUME-EVIDENCE.md          honest, project-scoped resume language
```

## What I would do next

- Add a schema registry (Avro/JSON Schema with compatibility checks) instead
  of a code-shared contract — the right move once multiple teams produce to
  the topic.
- Move the watermark bookkeeping from a `max()` over silver to a small
  state table, and add streaming data-quality metrics (DLQ rate alerts,
  late-event rate) as a monitored output.
- Run the same job on Databricks with Unity Catalog tables and a
  Databricks Jobs schedule for the gold aggregation, matching how I run
  batch medallion pipelines in production.
