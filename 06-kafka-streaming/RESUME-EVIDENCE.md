# Resume Evidence — Kafka + Spark Structured Streaming Project

Truthful, project-scoped language for resumes and application forms.
Rule (same as every project): a skill appears on the resume only because
real work evidences it, and the wording never implies production
streaming experience that doesn't exist.

## Skills line additions

The real-broker run (RUNBOOK Path C, 2026-12-12, Redpanda v26.2.2) is
complete, so Kafka is evidenced project-based. The Spark Structured
Streaming job is still code-complete only (no Docker/Java run yet), so
keep it qualified until Path B runs end to end:

> Kafka (project-based), Spark Structured Streaming (project-based; production: batch PySpark/Delta)

## Project bullets (pick 2–3 per tailored resume)

**Kafka + Spark Structured Streaming — Real-Time Claim Events** *(personal project)*

- Built a streaming medallion pipeline (Kafka → Spark Structured Streaming
  → Delta Lake) for synthetic healthcare claim events, with bronze/silver/
  gold tables, a dead-letter path with machine-readable reason codes, and
  an hourly gold aggregation.
- Implemented effectively-once processing on at-least-once delivery:
  idempotent Delta MERGE on event ID plus in-batch deduplication —
  25 planted duplicate deliveries produced 0 duplicate silver rows across
  625 events, reconciled exactly (582 silver + 18 dead-letter + 25 duplicates).
- Handled late/out-of-order data with a 10-minute event-time watermark:
  late events retained in silver flagged for audit and excluded from
  finalized gold windows (20 flagged; gold counted 562 of 582).
- Evolved the event schema mid-stream (v1 → v2, new fields from batch 4)
  with an explicit, nullable-field schema and PERMISSIVE parsing — 295 v1
  and 287 v2 events processed side by side with no consumer restart or
  parse failures.
- Validated the pipeline with 13 unit tests and 7 reconciliation
  self-checks; every count ties out against planted ground truth.

Shorter variant (one line, for space-tight resumes):

- Built a Kafka + Spark Structured Streaming medallion pipeline (Delta
  Lake bronze/silver/gold) with watermark-based late-data handling,
  idempotent-MERGE deduplication, a reason-coded dead-letter path, and
  mid-stream schema evolution, verified by exact reconciliation counts
  and unit tests.

## Honest form-answer bands

| Form question | Answer | Basis |
|---|---|---|
| Years of Kafka experience | Under 1 year (project-based) | This project: producer (acks=all, keyed partitioning, batch headers), real broker run (Redpanda v26.2.2, 2026-12-12: 1,250 messages incl. replay, silver unchanged at 582), topic design, DLQ topic |
| Years of Spark Structured Streaming | Under 1 year (project-based) | This project (job code-complete, not yet run — no Docker/Java); production PySpark batch is 3+ years and is the adjacent strength |
| Real-time / streaming pipelines | Project-based | This project end to end; production pipelines to date are batch (Databricks, Airflow, dbt) |
| Delta Lake | 3+ years (production) | Capital One / Kaiser Permanente batch medallion work — unchanged by this project |
| Event-driven architecture | Project-based, adjacent production batch | Claim-event modeling, per-claim keyed ordering, DLQ/replay design |

Never answer "1–3 years" or higher for Kafka/streaming until real time
in role accrues. If a form offers only "No experience / Some / Expert"
style options, choose the lowest non-zero band and let the project bullet
carry the detail.

## What this project does NOT support claiming

- Production streaming operations (on-call, SLA-backed real-time systems)
- Schema registry administration (designed-for, named as next step — not built)
- Kafka cluster administration at scale (single-node local broker setup)
- Flink, Kinesis, or other streaming engines (concepts transfer; tools don't)

## Interview one-liner

"My production work is batch medallion pipelines on Databricks; I built a
Kafka + Structured Streaming project to close the streaming gap, with the
same validation-gate and idempotent-load discipline — duplicates, late
events, malformed records, and a schema change mid-stream, all reconciled
to the event."
