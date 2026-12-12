# Interview Prep — Kafka + Spark Structured Streaming

Honest framing to use throughout: *"My production experience is batch —
PySpark/Delta medallion pipelines on Databricks at Capital One and Kaiser
Permanente. I built this streaming project to close that gap deliberately,
and I designed it the way I'd design a production job: explicit schemas,
validation gates, idempotent loads, reconciliation counts. I haven't run
streaming in production yet, but I can walk you through every decision in
this pipeline and how it maps to the batch systems I have run."*

Never claim production streaming experience. Every answer below is
grounded in this project (real numbers from the verified run) plus the
adjacent batch experience.

---

**1. How does Structured Streaming handle late data? What is a watermark?**

A watermark is Spark's promise about event time: "I don't expect events
older than max-event-time-seen minus X." It bounds how long Spark keeps
state for aggregations and dedup — without it, state grows forever. In my
project the watermark is 10 minutes. Events arriving inside it update the
correct hourly window; events behind it are too late to change a finalized
window. I made a deliberate medallion choice: silver keeps late events
flagged `is_late_beyond_watermark` so nothing is silently lost, and gold
excludes them so finalized hours stay final. In the verified run, 20 of
582 silver events were flagged and gold counted 562. The tradeoff is
classic: a longer watermark means more accurate windows but more state
and later finalization; I picked 10 minutes because my planted late
events cluster at 2–8 minutes, with a tail at 15–40 — and in production
I'd set it from the observed lateness distribution of the source, not a
guess. This maps directly to batch: it's the same decision as choosing a
lookback window for late-arriving files in a daily load.

**2. Kafka gives at-least-once delivery. How do you get exactly-once results?**

You don't get exactly-once delivery; you build exactly-once *effects*.
Three layers in my project: the producer uses `acks=all` with the
idempotent producer so retries don't create broker-side duplicates; the
streaming job deduplicates within a micro-batch; and silver is written
with a Delta `MERGE` on `event_id`, so any replay — restart, reprocessing,
a duplicate arriving hours later — is a no-op. Kafka transactions +
Spark's checkpointed offsets give exactly-once *processing* within the
Kafka-to-Spark hop, but the sink still needs idempotence, which is why
the MERGE matters. Proof from my run: 25 planted duplicates, 0 duplicate
rows in silver, and re-running the producer grows bronze but leaves
silver at 582. In batch I do the same thing — idempotent MERGE loads
keyed on business keys are how I make re-runs safe at Capital One.

**3. Stateful deduplication vs. merge-based deduplication — when each?**

Stateful dedup (`dropDuplicates` with a watermark) is cheap and bounds
memory, but it forgets: once the watermark passes an event, its ID leaves
the state store, and a very late duplicate can slip through. Merge-based
dedup never forgets — the table itself is the state — but it costs a
merge per micro-batch and needs the key indexed/partitioned sensibly. I
use both where each belongs: the gold streaming aggregation uses
`dropDuplicatesWithinWatermark` (bounded state is the point there), while
silver correctness rests on the MERGE. My unit tests include the exact
failure case: a duplicate replayed after its dedup state was pruned,
still dropped by the merge layer. Interviewers like this because it's the
question that separates "I used dropDuplicates" from understanding its
limits.

**4. How do you handle schema evolution in a stream?**

In this project the producer switches from schema v1 to v2 mid-stream,
adding `submission_channel` and `denial_reason_code`. The consumer
declares an explicit schema with the v2 fields nullable, parses in
PERMISSIVE mode, and keeps the raw payload in bronze — so v1 events parse
with nulls, v2 events populate the new fields, and unknown extra fields
survive in bronze for later backfill. No restart, no failed parse: 295 v1
and 287 v2 rows coexist in silver. The production-grade version of this
is a schema registry (Confluent Schema Registry / Glue) with backward-
compatibility enforcement at produce time, so an incompatible change is
rejected before it reaches consumers. I used a shared code contract
because it's one producer and one consumer; I'd say exactly that, and
name the registry as the next step. Breaking changes (renames, type
changes) still need a new topic version or a dual-write migration —
additive nullable fields are the safe evolution path.

**5. What goes in a dead-letter queue, and what do you do with it?**

Anything that fails the contract: unparseable JSON, missing keys, invalid
timestamps, values outside the domain. My DLQ stores the raw payload,
Kafka coordinates (topic/partition/offset), and a machine-readable
`reason_code` — 18 planted bad records, 3 each of six codes. Two design
points: PERMISSIVE parsing means one bad record never kills the query,
and the DLQ is a table (optionally republished to a DLQ topic), so it's
queryable — you can measure the DLQ rate by reason code, alert on it, fix
the producer, and replay from bronze after a fix. A DLQ you never look at
is just a slower `/dev/null`; the value is the feedback loop. In batch I
run the same pattern as validation gates that quarantine bad rows with
reason codes instead of failing the whole load.

**6. How does Kafka partitioning affect ordering and parallelism?**

Ordering is guaranteed only within a partition. My producer keys by
`claim_id`, so every event for one claim lands on one partition in order,
while different claims spread across 3 partitions and Spark reads them in
parallel. The failure mode to avoid is a hot key — if one claim (or one
tenant) dominates traffic, its partition becomes the bottleneck and lag
concentrates there. Key choice is a tradeoff between ordering scope and
load balance; if I didn't need per-claim ordering, I'd key by nothing and
let Kafka round-robin. Partition count is also your parallelism ceiling
for consumers, and increasing it later breaks key-to-partition mapping
for existing keys — so it's a decision to make deliberately, which is
why the topic-creation script documents the reasoning.

**7. What does checkpointing actually store, and what happens on restart?**

The checkpoint stores source offsets (which Kafka offsets each
micro-batch consumed), the commit log, and state-store snapshots for
stateful operators. On restart, Spark resumes from the last committed
batch: it re-reads only uncommitted offsets, and because my sink is an
idempotent MERGE, even a batch that was partially written before a crash
replays harmlessly. Two operational rules I follow: one checkpoint
directory per query, never shared; and never delete the checkpoint
without also resetting the sink, or you'll skip data. Changing the query
(e.g. adding a stateful operator) can make an old checkpoint
incompatible — that's a planned migration with a new checkpoint and a
backfill from bronze, which is exactly why bronze keeps every raw
delivery.

**8. Append vs. update vs. complete output modes — how do you choose?**

Append emits each row once and requires a watermark for aggregations, so
Spark knows when a window is final — that's my gold streaming mode:
each hour is emitted once the watermark passes it. Update emits only
changed rows, which suits upsert-style sinks and dashboards that tolerate
corrections. Complete re-emits the whole result table every trigger —
fine for small aggregates, wasteful at scale. My rule: append when
downstream wants finalized, immutable results (reporting, billing);
update when downstream is a serving layer that can apply corrections.
The batch gold mode in my project is the honest default when hourly
freshness is enough — streaming the aggregation adds state management
for latency nobody asked for. Knowing when *not* to stream is part of
the answer.

**9. Why a medallion architecture for streaming? Isn't bronze wasteful?**

Bronze is the replay source of truth: raw payloads plus Kafka
coordinates, append-only, cheap. When silver logic changes — a new
validation rule, a schema fix, a bug — I rebuild silver from bronze
instead of begging the producer to resend, and Kafka retention stops
being my recovery window. Silver is where the contract is enforced
(typed, deduped, flagged); gold is the shaped answer. It costs storage,
and storage is the cheapest part of the system; the expensive part is
reprocessing you can't do. This is identical to my batch medallion work
on Databricks — streaming changes the ingestion cadence, not the
layering logic.

**10. Kafka vs. Kinesis (or Event Hubs) — how do you choose?**

Kafka is the portable, ecosystem-rich default: open protocol, schema
registry, Kafka Connect, runs anywhere including on-prem and Databricks
— my production stack is Databricks/AWS, and Kafka fits both. Kinesis is
the low-ops AWS-native choice: no brokers to run, but shard management,
a 1 MB record limit, weaker tooling, and AWS lock-in. The deciding
factors are usually operational: if the team already runs Kafka or needs
portability and the Connect ecosystem, Kafka; if it's a small AWS-only
team that wants zero broker operations, Kinesis is defensible. The
consumer-side design — watermarks, dedup, DLQ, idempotent sinks —
transfers almost unchanged, which is the part I'd emphasize: the
streaming *patterns* are the skill, the broker is replaceable.

**11. How do you monitor a streaming job? What do you alert on?**

Four signals: consumer lag (is the job keeping up — Kafka lag per
partition, not just total), batch duration vs. trigger interval (if
processing time exceeds the trigger, you're falling behind), DLQ rate by
reason code (a spike means a producer broke the contract), and
late-event rate (a shift means upstream latency changed and the
watermark may need revisiting). Plus state-store size growth for
stateful queries. In my project these are all derivable from the tables
— bronze vs. silver vs. DLQ counts reconcile every batch, which is the
same reconciliation discipline I use in batch: 582 + 18 + 25 = 625, and
if that identity ever breaks, something is wrong before any dashboard
shows it.

**12. Event time vs. processing time — where do people get bitten?**

Aggregating on processing time (when Spark saw the event) instead of
event time (when it happened) silently misattributes late events to the
wrong window. My gold aggregation windows on `event_timestamp`, with
Kafka's ingestion timestamp kept separately for lag measurement. The
subtle version: clock skew and out-of-order arrival mean "now" differs
per partition, which is why the watermark is computed from observed
event times, not wall clock. In healthcare claims data this matters
concretely — a claim adjudicated at 23:58 but delivered at 00:04 belongs
to the previous day's numbers, and finance will find it if you get it
wrong. My batch work has the same issue with late-arriving files; event
time is the streaming name for a problem I've already had.

**13. How would you scale this from a demo to production volume?**

Partition the topic to match target parallelism, run the Spark job on a
cluster (Databricks in my case) with the state store on reliable storage,
partition silver by event date (already done) and consider Z-ordering/
liquid clustering on `claim_id` for merge performance, and move
watermark bookkeeping off the `max()` scan onto a state table. Add the
schema registry, DLQ-rate alerting, and a backfill runbook (replay
bronze → silver with the MERGE making it safe). The design choices that
would *not* change: explicit schema, DLQ with reason codes, idempotent
MERGE sink, bronze as replay source. Scale changes the infrastructure,
not the correctness model — that's the point of building it this way at
demo size.

**14. Your experience is batch. Why should we trust you with streaming?**

Because the hard parts of streaming are the parts I already do:
idempotent loads, schema contracts, data-quality gates with quarantine,
reconciliation that has to tie out, and medallion design on Delta Lake.
What streaming adds is state management over time — watermarks, dedup
windows, checkpointing — and I built this project specifically to learn
and demonstrate those, with planted duplicates, late events, malformed
records, and a mid-stream schema change, all verified by reconciliation
counts and unit tests. I'd rather show you a small system I understand
completely, including where it would break at scale, than claim
production streaming experience I don't have. My batch pipelines at
Capital One handle multi-terabyte history across 6 source systems with
the same shift-left quality approach this project uses — validation at
the gate, so bad records never reach a report.

---

## Numbers to have memorized

- 625 raw deliveries = 582 silver + 18 DLQ + 25 duplicates dropped
- DLQ: 6 reason codes × 3 each
- Schema: 295 v1 rows, 287 v2 rows; v2 starts at batch 4
- Watermark: 10 minutes; 20 events flagged late, gold counts 562
- Gold: 13 hourly rows; busiest hour 09:00 (381 events)
- Producer: `acks=all`, idempotent, keyed by `claim_id`, 3 partitions
- Tests: 13 unit tests, 7 reconciliation self-checks, all passing
