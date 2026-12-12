"""Spark Structured Streaming consumer: Kafka -> Delta medallion (bronze/silver/DLQ).

Pipeline
--------
1. ``readStream`` from Kafka (raw topic), keeping Kafka metadata
   (topic / partition / offset / timestamp) on every record.
2. Parse JSON with an explicit schema built from the shared contract in
   ``event_schema.py`` (PERMISSIVE mode + corrupt-record capture, so one bad
   payload can never kill the query).
3. Validate with the same rules as the Python fallback; every rejected
   record is routed to the dead-letter Delta table (and optionally back to a
   Kafka DLQ topic) with a machine-readable ``reason_code``.
4. Deduplicate on ``event_id`` and flag late arrivals against a 10-minute
   event-time watermark (max event time seen so far, minus 10 minutes).
5. Write with ``foreachBatch`` + Delta ``MERGE`` on ``event_id``: replaying
   a micro-batch (restart, reprocessing, a duplicate arriving hours later)
   is idempotent, giving effectively-once silver rows on top of Kafka's
   at-least-once delivery.

Why the watermark is a flag here, not a filter: a watermark on the main
stream would silently drop malformed and very-late rows before they could
reach the DLQ or silver. Silver keeps every valid event (late ones flagged
``is_late_beyond_watermark``); the watermark does its state-bounding job in
the gold aggregation (``gold_aggregation.py``), where late rows are excluded
from the hourly windows. Same semantics as the pure-Python fallback demo.
6. Bronze keeps every raw payload exactly as delivered — the replay source
   of truth if silver logic ever needs to be rebuilt.

Schema evolution: the explicit schema includes the v2 fields
(``submission_channel``, ``denial_reason_code``) as nullable. v1 payloads
parse with nulls; unknown extra fields stay in bronze. A producer adding a
field mid-stream needs no consumer restart.

Run (after `docker compose up -d` and topic creation):
    python3 src/streaming_job.py \
        --bootstrap localhost:9092 \
        --lakehouse ./lakehouse \
        --checkpoint ./checkpoints/claim_stream

Requires Java 17, pyspark 3.5.x, delta-spark 3.2.x (see requirements.txt).
"""

from __future__ import annotations

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from event_schema import ALL_FIELDS, EVENT_TYPES, SOURCE_SYSTEMS  # noqa: E402

RAW_TOPIC = "claim-status-events-raw"
DLQ_TOPIC = "claim-status-events-dlq"
WATERMARK_DELAY = "10 minutes"

KIND_TO_SPARK = {
    "string": "StringType",
    "double": "DoubleType",
    "int": "IntegerType",
    "timestamp": "TimestampType",
}


def build_spark(app_name: str = "claim-status-streaming"):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,"
            "io.delta:delta-spark_2.12:3.2.0",
        )
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def event_struct_type():
    """Explicit schema from the shared contract — never infer on a stream."""
    from pyspark.sql import types as T

    fields = []
    for name, kind in ALL_FIELDS:
        spark_type = getattr(T, KIND_TO_SPARK[kind])()
        fields.append(T.StructField(name, spark_type, True))
    # PERMISSIVE parsing parks unparseable payloads here instead of failing.
    fields.append(T.StructField("_corrupt_record", T.StringType(), True))
    return T.StructType(fields)


def reason_code_expression():
    """Spark expression mirroring event_schema.validate_event's checks."""
    from pyspark.sql import functions as F

    event_types = ", ".join(f"'{t}'" for t in EVENT_TYPES)
    sources = ", ".join(f"'{s}'" for s in SOURCE_SYSTEMS)
    return (
        F.when(F.col("parsed._corrupt_record").isNotNull(), "INVALID_JSON")
        .when(F.col("parsed.event_id").isNull(), "MISSING_EVENT_ID")
        .when(F.col("parsed.claim_id").isNull(), "MISSING_CLAIM_ID")
        .when(F.col("parsed.event_type").isNull(), "MISSING_EVENT_TYPE")
        .when(
            ~F.expr(f"parsed.event_type IN ({event_types})"), "UNKNOWN_EVENT_TYPE"
        )
        .when(F.col("parsed.event_timestamp").isNull(), "INVALID_EVENT_TIMESTAMP")
        .when(
            F.col("parsed.source_system").isNotNull()
            & ~F.expr(f"parsed.source_system IN ({sources})"),
            "UNKNOWN_SOURCE_SYSTEM",
        )
        .when(F.col("parsed.amount_usd") < 0, "NEGATIVE_AMOUNT")
        .otherwise(None)
    )


def parsed_stream(spark, bootstrap: str, topic: str, starting_offsets: str):
    from pyspark.sql import functions as F

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )
    return raw.select(
        F.col("value").cast("string").alias("raw_payload"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.from_json(
            F.col("value").cast("string"),
            event_struct_type(),
            {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"},
        ).alias("parsed"),
        F.current_timestamp().alias("ingested_at"),
    ).withColumn("reason_code", reason_code_expression())


def current_watermark(spark, silver_path: str):
    """Watermark = max event time already in silver, minus the delay.

    Computed at micro-batch boundaries (never mid-batch), mirroring how
    Structured Streaming advances its watermark between triggers. At demo
    scale a max() over silver is fine; at production scale this would read
    a small state/watermark table maintained by the job instead.
    """
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    if not DeltaTable.isDeltaTable(spark, silver_path):
        return None
    row = (
        spark.read.format("delta").load(silver_path)
        .agg(F.max("event_timestamp").alias("max_ts"))
        .first()
    )
    if row is None or row["max_ts"] is None:
        return None
    from datetime import timedelta

    return row["max_ts"] - timedelta(minutes=10)


def write_batch(batch_df, batch_id, lakehouse: str, dlq_to_kafka: bool, bootstrap: str):
    """foreachBatch sink: bronze (all) -> DLQ (invalid) -> silver (MERGE)."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    if batch_df.isEmpty():
        return
    batch_df = batch_df.withColumn("batch_id", F.lit(batch_id))

    # --- bronze: every delivery, exactly as it arrived ---------------------
    bronze = batch_df.select(
        "raw_payload", "kafka_topic", "kafka_partition", "kafka_offset",
        "kafka_timestamp", "ingested_at", "batch_id",
    )
    (
        bronze.write.format("delta")
        .mode("append")
        .save(os.path.join(lakehouse, "bronze_claim_events"))
    )

    # --- DLQ: rejected payloads with reason codes --------------------------
    dlq = batch_df.filter(F.col("reason_code").isNotNull()).select(
        "raw_payload", "reason_code", "kafka_topic", "kafka_partition",
        "kafka_offset", "kafka_timestamp", "ingested_at", "batch_id",
    )
    if not dlq.isEmpty():
        dlq.write.format("delta").mode("append").save(
            os.path.join(lakehouse, "dlq_claim_events")
        )
        if dlq_to_kafka:
            (
                dlq.select(
                    F.col("reason_code").alias("key"),
                    F.to_json(F.struct("*")).alias("value"),
                )
                .write.format("kafka")
                .option("kafka.bootstrap.servers", bootstrap)
                .option("topic", DLQ_TOPIC)
                .save()
            )

    # --- silver: valid rows, idempotent MERGE on event_id ------------------
    silver_path = os.path.join(lakehouse, "silver_claim_events")
    watermark = current_watermark(batch_df.sparkSession, silver_path)
    silver = (
        batch_df.filter(F.col("reason_code").isNull())
        .select(
            "parsed.event_id", "parsed.claim_id", "parsed.member_id",
            "parsed.provider_id", "parsed.event_type", "parsed.event_timestamp",
            "parsed.source_system", "parsed.amount_usd", "parsed.schema_version",
            "parsed.submission_channel", "parsed.denial_reason_code",
            "kafka_topic", "kafka_partition", "kafka_offset", "ingested_at",
            "batch_id",
        )
        .withColumn("event_date", F.to_date("event_timestamp"))
        .withColumn(
            "is_late_beyond_watermark",
            F.lit(False) if watermark is None
            else F.col("event_timestamp") < F.lit(watermark),
        )
        # Dedup inside the micro-batch first; the MERGE handles cross-batch.
        .dropDuplicates(["event_id"])
    )
    if DeltaTable.isDeltaTable(batch_df.sparkSession, silver_path):
        target = DeltaTable.forPath(batch_df.sparkSession, silver_path)
        (
            target.alias("t")
            .merge(silver.alias("s"), "t.event_id = s.event_id")
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        (
            silver.write.format("delta")
            .mode("overwrite")
            .partitionBy("event_date")
            .save(silver_path)
        )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default=RAW_TOPIC)
    parser.add_argument("--lakehouse", default="./lakehouse")
    parser.add_argument("--checkpoint", default="./checkpoints/claim_stream")
    parser.add_argument("--starting-offsets", default="earliest")
    parser.add_argument("--trigger-seconds", type=int, default=10)
    parser.add_argument("--dlq-to-kafka", action="store_true",
                        help="also publish rejected records to the DLQ topic")
    args = parser.parse_args()

    spark = build_spark()
    stream = parsed_stream(spark, args.bootstrap, args.topic, args.starting_offsets)

    # No watermark filter on this stream by design (see module docstring):
    # every delivery must reach bronze, every rejection the DLQ. The
    # watermark bounds state in the gold aggregation instead.
    query = (
        stream.writeStream.foreachBatch(
            lambda df, bid: write_batch(
                df, bid, args.lakehouse, args.dlq_to_kafka, args.bootstrap
            )
        )
        .option("checkpointLocation", args.checkpoint)
        .trigger(processingTime=f"{args.trigger_seconds} seconds")
        .start()
    )
    print("streaming query started; Ctrl-C to stop")
    query.awaitTermination()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
