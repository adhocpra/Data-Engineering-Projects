"""
03_gold_aggregates — Fabric Lakehouse gold layer
Author: Pravat Adhikari (GitHub: adhocpra)

Purpose:
  Build report-ready gold Delta tables for the Power BI semantic model
  (Direct Lake): a star schema plus monthly aggregates.

Gold tables:
  - gold_dim_provider      (dimension, from silver_providers)
  - gold_dim_date          (date dimension, 2025 calendar)
  - gold_fact_claims       (fact: one row per silver claim + encounter attrs)
  - gold_agg_provider_monthly   (provider x month rollup)
  - gold_agg_diagnosis_monthly  (diagnosis x month rollup)

Design choices:
  - Gold is fully rebuilt (overwrite) from silver each run: idempotent,
    easy to reason about at portfolio scale. In production this becomes
    an incremental MERGE on claim_id with a watermark — noted in README.
  - Denial rate and paid-to-billed ratio are computed in DAX (semantic
    model) as well as stored here for SQL-endpoint consumers.
"""

from __future__ import annotations

try:
    from pyspark.sql import SparkSession, functions as F
except ImportError:
    SparkSession = None  # type: ignore
    F = None  # type: ignore


def get_spark():
    if SparkSession is None:
        raise RuntimeError("PySpark is not available in this environment.")
    return SparkSession.builder.appName("03_gold_aggregates").getOrCreate()


def write_gold(df, table: str) -> None:
    (
        df.write.format("delta").mode("overwrite")
        .option("overwriteSchema", "true").saveAsTable(table)
    )
    print(f"{table}: {df.count():,} rows")


def build_dim_provider(spark) -> None:
    providers = spark.table("silver_providers")
    dim = providers.select(
        "provider_id", "provider_name", "specialty", "facility_type",
        "state", "is_active",
    )
    write_gold(dim, "gold_dim_provider")


def build_dim_date(spark) -> None:
    # 2025 calendar dimension generated in Spark (no external file needed).
    dim = (
        spark.range(1)
        .select(F.explode(F.sequence(F.to_date(F.lit("2025-01-01")),
                                      F.to_date(F.lit("2025-12-31")))).alias("date"))
        .withColumn("date_key", F.date_format("date", "yyyyMMdd").cast("int"))
        .withColumn("year", F.year("date"))
        .withColumn("quarter", F.quarter("date"))
        .withColumn("month", F.month("date"))
        .withColumn("month_name", F.date_format("date", "MMMM"))
        .withColumn("year_month", F.date_format("date", "yyyy-MM"))
        .withColumn("day_of_week", F.date_format("date", "EEEE"))
    )
    write_gold(dim, "gold_dim_date")


def build_fact_claims(spark) -> None:
    claims = spark.table("silver_claims")
    encounters = spark.table("silver_encounters").select(
        "encounter_id", "encounter_date", "encounter_type", "length_of_stay_days"
    )
    fact = (
        claims.join(encounters, on="encounter_id", how="left")
        .withColumn("submitted_date_key",
                    F.date_format("claim_submitted_date", "yyyyMMdd").cast("int"))
        .withColumn("is_denied", (F.col("claim_status") == "Denied").cast("int"))
        .withColumn("is_paid", (F.col("claim_status") == "Paid").cast("int"))
        .withColumn("paid_to_billed_ratio",
                    F.when(F.col("billed_amount") > 0,
                           F.col("paid_amount") / F.col("billed_amount")).otherwise(F.lit(0)))
        .select(
            "claim_id", "encounter_id", "provider_id", "patient_id_synthetic",
            "claim_submitted_date", "submitted_date_key", "claim_status",
            "billed_amount", "paid_amount", "paid_to_billed_ratio",
            "is_denied", "is_paid", "denial_reason", "diagnosis_code",
            "encounter_date", "encounter_type", "length_of_stay_days",
            "source_system",
        )
    )
    write_gold(fact, "gold_fact_claims")


def build_agg_provider_monthly(spark) -> None:
    fact = spark.table("gold_fact_claims")
    providers = spark.table("gold_dim_provider")
    agg = (
        fact.withColumn("year_month", F.date_format("claim_submitted_date", "yyyy-MM"))
        .groupBy("provider_id", "year_month")
        .agg(
            F.count("*").alias("claim_count"),
            F.sum("billed_amount").alias("total_billed"),
            F.sum("paid_amount").alias("total_paid"),
            F.sum("is_denied").alias("denied_count"),
            F.avg("paid_amount").alias("avg_paid_per_claim"),
        )
        .withColumn("denial_rate", F.col("denied_count") / F.col("claim_count"))
        .join(providers.select("provider_id", "provider_name", "specialty"),
              on="provider_id", how="left")
    )
    write_gold(agg, "gold_agg_provider_monthly")


def build_agg_diagnosis_monthly(spark) -> None:
    fact = spark.table("gold_fact_claims")
    agg = (
        fact.withColumn("year_month", F.date_format("claim_submitted_date", "yyyy-MM"))
        .groupBy("diagnosis_code", "year_month")
        .agg(
            F.count("*").alias("claim_count"),
            F.sum("billed_amount").alias("total_billed"),
            F.sum("paid_amount").alias("total_paid"),
            F.sum("is_denied").alias("denied_count"),
        )
        .withColumn("denial_rate", F.col("denied_count") / F.col("claim_count"))
    )
    write_gold(agg, "gold_agg_diagnosis_monthly")


def main() -> None:
    spark = get_spark()
    build_dim_provider(spark)
    build_dim_date(spark)
    build_fact_claims(spark)
    build_agg_provider_monthly(spark)
    build_agg_diagnosis_monthly(spark)
    print("Gold build complete. Next: build the Power BI semantic model (Direct Lake) per docs/power-bi-semantic-model.md.")


if __name__ == "__main__":
    main()
