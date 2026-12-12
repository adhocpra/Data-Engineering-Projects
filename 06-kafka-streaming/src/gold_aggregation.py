"""Gold aggregation: claim events per type per hour.

Two modes, same output table (``gold_claim_events_hourly``):

* ``--mode batch`` (default): reads silver Delta, excludes rows flagged
  ``is_late_beyond_watermark``, aggregates by event-hour window and type,
  and MERGEs into gold. Simple, restartable, and the right default when
  hourly freshness is enough.
* ``--mode streaming``: a true streaming aggregation over the silver Delta
  stream — ``withWatermark`` bounds the aggregation state,
  ``dropDuplicatesWithinWatermark`` bounds dedup state, and append output
  mode emits each hourly window once the watermark passes its end. Late
  events arriving behind the watermark are dropped from the aggregation
  (they remain in silver, flagged — nothing is lost, it just cannot rewrite
  a finalized hour).

Run:
    python3 src/gold_aggregation.py --lakehouse ./lakehouse
    python3 src/gold_aggregation.py --lakehouse ./lakehouse --mode streaming
"""

from __future__ import annotations

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from streaming_job import WATERMARK_DELAY, build_spark  # noqa: E402


def hourly_aggregation(df):
    from pyspark.sql import functions as F

    return (
        df.groupBy(
            F.window("event_timestamp", "1 hour").alias("event_window"),
            F.col("event_type"),
        )
        .agg(
            F.count("*").alias("event_count"),
            F.round(F.sum("amount_usd"), 2).alias("total_amount_usd"),
        )
        .select(
            F.col("event_window.start").alias("event_hour"),
            "event_type",
            "event_count",
            "total_amount_usd",
        )
    )


def run_batch(spark, lakehouse: str) -> None:
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    silver_path = os.path.join(lakehouse, "silver_claim_events")
    gold_path = os.path.join(lakehouse, "gold_claim_events_hourly")

    silver = (
        spark.read.format("delta")
        .load(silver_path)
        .filter(~F.col("is_late_beyond_watermark"))
    )
    gold = hourly_aggregation(silver)

    if DeltaTable.isDeltaTable(spark, gold_path):
        target = DeltaTable.forPath(spark, gold_path)
        (
            target.alias("t")
            .merge(
                gold.alias("s"),
                "t.event_hour = s.event_hour AND t.event_type = s.event_type",
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        gold.write.format("delta").mode("overwrite").save(gold_path)

    result = spark.read.format("delta").load(gold_path).orderBy("event_hour", "event_type")
    print(f"gold rows: {result.count()}")
    result.show(50, truncate=False)


def run_streaming(spark, lakehouse: str, checkpoint: str) -> None:
    silver_path = os.path.join(lakehouse, "silver_claim_events")
    gold_path = os.path.join(lakehouse, "gold_claim_events_hourly")

    silver_stream = spark.readStream.format("delta").load(silver_path)
    aggregated = hourly_aggregation(
        silver_stream.withWatermark("event_timestamp", WATERMARK_DELAY)
        .dropDuplicatesWithinWatermark(["event_id"])
    )
    query = (
        aggregated.writeStream.format("delta")
        .outputMode("append")  # each hour emitted once, when the watermark passes it
        .option("checkpointLocation", checkpoint)
        .start(gold_path)
    )
    print("gold streaming aggregation started; Ctrl-C to stop")
    query.awaitTermination()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lakehouse", default="./lakehouse")
    parser.add_argument("--mode", choices=["batch", "streaming"], default="batch")
    parser.add_argument("--checkpoint", default="./checkpoints/gold_hourly")
    args = parser.parse_args()

    spark = build_spark(app_name="claim-events-gold")
    if args.mode == "batch":
        run_batch(spark, args.lakehouse)
    else:
        run_streaming(spark, args.lakehouse, args.checkpoint)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
