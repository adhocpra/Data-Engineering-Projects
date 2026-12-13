# RUNBOOK — Kafka + Spark Structured Streaming project

Exact steps to run this project end to end, what to expect at each step,
and how to prove the dedup / DLQ / watermark / schema-evolution behavior
with your own eyes. Two paths:

- **Path A (5 minutes, no installs beyond Python 3):** the pure-Python
  fallback. Verifies all the transformation logic.
- **Path B (30–45 minutes first time):** real Kafka in Docker + Spark
  Structured Streaming + Delta Lake.
- **Path C (10 minutes, no Docker/Java):** real Kafka-API broker binary
  (verified with single-node Redpanda v26.2.2) + the Python consumer.
  This is the run recorded in the README's "Verified run — real broker"
  section (2026-12-12).

Do Path A first either way — it produces the expected numbers Path B must
match.

---

## Path A — fallback demo (no Docker, no Spark)

Prerequisite: Python 3.10+. Nothing to pip-install.

```bash
cd kafka-streaming-project
python3 src/fallback_demo.py
python3 -m unittest discover -s tests -v
```

Expected output (deterministic, seed 42):

```
batch 1: delivered=104 silver_total=97 dlq_total=3 watermark=2026-12-11 09:04:55+00:00
batch 2: delivered=106 silver_total=195 dlq_total=5 watermark=2026-12-11 09:19:15+00:00
batch 3: delivered=106 silver_total=295 dlq_total=5 watermark=2026-12-11 09:34:58+00:00
batch 4: delivered=102 silver_total=394 dlq_total=6 watermark=2026-12-11 09:49:48+00:00
batch 5: delivered=102 silver_total=488 dlq_total=12 watermark=2026-12-11 10:04:58+00:00
batch 6: delivered=105 silver_total=582 dlq_total=18 watermark=2026-12-11 10:19:52+00:00

=== FALLBACK DEMO SUMMARY ===
raw deliveries (bronze rows) : 625
silver rows (deduped, valid) : 582
duplicates dropped           : 25 (stateful=25, merge=0)
dead-letter rows             : 18 {...6 reason codes, 3 each...}
late beyond watermark        : 20 kept in silver, excluded from gold
schema v1 / v2 silver rows   : 295 / 287
gold hourly rows             : 13 (events counted: 562)
...
check ...: PASS   (7 checks)
```

Unit tests: `Ran 13 tests ... OK`.

Outputs land in `outputs/fallback/`: `bronze.jsonl` (625 lines),
`silver.jsonl` (582), `dlq.jsonl` (18), `gold_hourly.jsonl` (13),
`metrics.json` (full reconciliation + ground truth).

### Verify the four behaviors by hand (Path A)

```bash
# 1) Dedup proof: no event_id appears twice in silver
python3 -c "
import json
ids=[json.loads(l)['event_id'] for l in open('outputs/fallback/silver.jsonl')]
print(len(ids), len(set(ids)))   # expect: 582 582
"

# 2) DLQ proof: every malformed record is there, with a reason
python3 -c "
import json, collections
rows=[json.loads(l) for l in open('outputs/fallback/dlq.jsonl')]
print(collections.Counter(r['reason_code'] for r in rows))
print(rows[0]['reason_code'], '-', rows[0]['reason_detail'])
"

# 3) Schema evolution: v1 rows have null v2 fields, v2 rows populate them
python3 -c "
import json
rows=[json.loads(l) for l in open('outputs/fallback/silver.jsonl')]
v1=[r for r in rows if r['schema_version']==1]
v2=[r for r in rows if r['schema_version']==2]
print('v1:', len(v1), 'channels:', set(r['submission_channel'] for r in v1))
print('v2:', len(v2), 'channels:', set(r['submission_channel'] for r in v2))
print('denied with reason code:', sum(1 for r in v2 if r['denial_reason_code']))
"

# 4) Watermark proof: flagged rows exist in silver but not in gold totals
python3 -c "
import json
rows=[json.loads(l) for l in open('outputs/fallback/silver.jsonl')]
gold=[json.loads(l) for l in open('outputs/fallback/gold_hourly.jsonl')]
late=sum(r['is_late_beyond_watermark'] for r in rows)
print('silver:', len(rows), 'late-flagged:', late, 'gold counted:', sum(g['event_count'] for g in gold))
"   # expect: silver 582, late 20, gold 562
```

---

## Path C — real broker binary + Python consumer (verified 2026-12-12)

No Docker, no Java. Any Kafka-API broker works; the recorded run used a
single-node Redpanda v26.2.2 binary (1 shard, 512M):

```bash
rpk redpanda start --check=false --smp 1 --memory 512M \
  --reserve-memory 0M --overprovisioned \
  --kafka-addr PLAINTEXT://127.0.0.1:9092 \
  --advertise-kafka-addr PLAINTEXT://127.0.0.1:9092 \
  --rpc-addr 127.0.0.1:33145 --advertise-rpc-addr 127.0.0.1:33145
rpk topic create claim-status-events-raw -p 3 -r 1 --brokers 127.0.0.1:9092
rpk topic create claim-status-events-dlq -p 1 -r 1 --brokers 127.0.0.1:9092

pip install kafka-python-ng   # kafka-python 2.0.2 is broken on Python 3.12

# terminal 1 — consumer (stops after 1,250 messages = two passes)
python3 src/kafka_consumer.py --bootstrap 127.0.0.1:9092 \
  --max-messages 1250 --out-dir outputs/kafka-run

# terminal 2 — produce, then replay the same seed against the live consumer
python3 src/produce_events.py --bootstrap 127.0.0.1:9092 --rate 500
python3 src/produce_events.py --bootstrap 127.0.0.1:9092 --rate 500 \
  --batch-id-start 7
```

Expected consumer summary (exact, seed 42): consumed 1,250
(partitions 428/422/400), silver 582 (582 unique event_ids — the replay
adds none), duplicates removed 632 (86 stateful + 546 merge), DLQ 36
(6 per reason code) republished to the DLQ topic, late beyond watermark
20, schema v1/v2 = 295/287, gold 13 rows / 562 events, reconciliation
582 + 36 + 632 = 1,250. First-pass numbers match Path A exactly.
Verify topic state with `rpk topic describe <topic> -p` (raw
high-watermarks 428/422/400, DLQ 36).

Scope note: broker/producer/consumer/DLQ topic are real; the consumer is
Python implementing the same rules as the Spark job, not Spark itself.

---

## Path B — Kafka + Spark + Delta end to end

### Prerequisites

1. **Docker Desktop** installed and running (Windows/Mac) or Docker Engine
   (Linux). Verify: `docker --version` and `docker compose version`.
2. **Java 17** (Spark 3.5 requires it; Java 8/11 will fail). Verify:
   `java -version`. On Windows, set `JAVA_HOME` to the JDK 17 folder.
3. **Python 3.10+** with pip. Create a venv:
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate        # Windows: .venv\Scripts\activate
   pip install -r requirements.txt  # pyspark 3.5.3, delta-spark 3.2.0, kafka-python
   ```
4. ~4 GB free RAM for Kafka + Spark local mode, and internet on first run
   (Spark downloads the Kafka/Delta jars once, then caches them).

### Run order

**Terminal 1 — Kafka:**

```bash
docker compose up -d
docker compose ps            # kafka should become (healthy) within ~30s
./scripts/create_topics.sh   # creates claim-status-events-raw + -dlq
```

Expected: topic list shows both topics. Optional visual check:
`docker compose --profile ui up -d`, then open http://localhost:8080.

**Terminal 2 — streaming job (start it BEFORE the producer, or after —
either works; it reads from earliest offsets):**

```bash
python3 src/streaming_job.py --bootstrap localhost:9092 --lakehouse ./lakehouse
```

Expected: Spark starts, downloads jars on first run (a few minutes), then
prints `streaming query started; Ctrl-C to stop`. Leave it running.

**Terminal 3 — producer:**

```bash
python3 src/produce_events.py --bootstrap localhost:9092
```

Expected: 6 batch lines, `published ... (total 625)`. At the default rate
of 20 msg/s this takes ~30 seconds. Use `--rate 200` to go faster.

**Watch it land (Terminal 2):** micro-batches process every 10 seconds.
Wait until the producer finishes plus ~30 seconds, then run the gold job
(Terminal 3):

```bash
python3 src/gold_aggregation.py --lakehouse ./lakehouse
```

Expected: `gold rows: 13` and a table matching the README's gold sample
(09:00 hour: 121 submitted, 81 adjudicated, 72 paid, 58 pended, 49 denied).

### Verify the four behaviors (Path B)

Run these in a Python shell with the venv active (`python3` then paste),
or save as a scratch script:

```python
from src.streaming_job import build_spark
spark = build_spark("verify")

bronze = spark.read.format("delta").load("./lakehouse/bronze_claim_events")
silver = spark.read.format("delta").load("./lakehouse/silver_claim_events")
dlq    = spark.read.format("delta").load("./lakehouse/dlq_claim_events")
gold   = spark.read.format("delta").load("./lakehouse/gold_claim_events_hourly")

print("bronze:", bronze.count())                    # expect 625
print("silver:", silver.count())                    # expect 582
print("dlq:", dlq.count())                          # expect 18

# Dedup proof: distinct event_ids == row count
print("distinct ids:", silver.select("event_id").distinct().count())  # 582

# DLQ proof: 3 rows per reason code
dlq.groupBy("reason_code").count().orderBy("reason_code").show()

# Schema evolution: v1 nulls, v2 populated
silver.groupBy("schema_version").count().show()     # 1 -> 295, 2 -> 287
silver.filter("schema_version = 2").select("submission_channel").distinct().show()

# Watermark proof: flagged in silver, excluded from gold
print("late flagged:", silver.filter("is_late_beyond_watermark").count())  # 20
print("gold events:", gold.agg({"event_count": "sum"}).collect()[0][0])    # 562
```

**Numbers must match Path A exactly** (625 / 582 / 18 / 295 / 287 / 20 /
562). The Spark job implements the same rules as the fallback; a mismatch
means a real bug — check the DLQ reason distribution first, it localizes
most parsing differences.

**Idempotence proof (the exactly-once-ish claim):** with the streaming job
still running, run the producer a second time with the same seed. Bronze
grows by another 625 rows (it records every delivery), DLQ grows by 18 —
but **silver stays at 582**, because the MERGE on `event_id` rejects every
replayed event. That is the whole design in one experiment. (Gold batch
mode is also safe to re-run: it MERGEs by hour+type.)

**Restart proof:** Ctrl-C the streaming job, restart it with the same
`--checkpoint` path. It resumes from the checkpointed offsets instead of
re-reading the topic; silver does not change.

### Optional: DLQ back to Kafka

Restart the streaming job with `--dlq-to-kafka` and rejected records are
also published to `claim-status-events-dlq`. Inspect with:

```bash
docker exec claim-stream-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic claim-status-events-dlq \
  --from-beginning --max-messages 5
```

### Teardown

```bash
# Ctrl-C the streaming job and gold job first
docker compose down        # stop Kafka, keep data volume
docker compose down -v     # stop Kafka AND delete all topic data
rm -rf lakehouse checkpoints   # wipe Delta tables + streaming state for a clean re-run
```

For a clean re-run from zero: `docker compose down -v`, delete
`lakehouse/` and `checkpoints/`, then repeat the run order. (If you wipe
the lakehouse but keep checkpoints, Spark will skip already-processed
offsets and silver will look empty — always wipe both together.)

### Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `docker: command not found` / compose fails | Docker Desktop not installed or not running | Install/start Docker Desktop; re-run `docker compose up -d` |
| Kafka container unhealthy, producer `NoBrokersAvailable` | Broker still starting, or port 9092 taken | Wait 30s and retry; check `docker compose logs kafka`; free port 9092 |
| Spark: `UnsupportedClassVersionError` / Java errors | Java is not 17 | Install JDK 17, set `JAVA_HOME`, verify `java -version` |
| Spark hangs on first run | Downloading Kafka/Delta jars | Give it a few minutes on first run; needs internet once |
| `ModuleNotFoundError: delta` / `kafka` | venv not active | Activate `.venv`, `pip install -r requirements.txt` |
| Silver empty after restart | Lakehouse wiped but checkpoint kept (or vice versa) | Wipe `lakehouse/` and `checkpoints/` together, re-run producer |
| Silver count < 582, DLQ > 18 | Parse difference vs fallback (e.g. timestamp format) | Inspect `dlq` rows by `reason_code`; compare the raw payload to `outputs/fallback/dlq.jsonl` |
| Gold streaming mode emits nothing | Watermark has not passed the first hour yet | Expected: append mode emits an hour only after the watermark passes it. Use batch mode for immediate results, or produce events spanning more hours |
| Windows: `winutils`/Hadoop warnings | Spark on Windows without Hadoop binaries | Harmless warnings for local Delta writes in most setups; if writes fail, run inside WSL2 — the whole Path B works there unchanged |

### What to capture for the portfolio

After a clean Path B run, save: (1) the verification output above
(counts + DLQ table), (2) a screenshot of the gold table, (3) optionally
the Kafka UI topic view showing 625 messages across 3 partitions. Update
the README's "Verification status" section to record the date and machine
of the end-to-end run.
