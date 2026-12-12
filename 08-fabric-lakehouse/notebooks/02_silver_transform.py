"""
02_silver_transform — Fabric Lakehouse silver layer
Author: Pravat Adhikari (GitHub: adhocpra)

Purpose:
  Turn bronze (raw strings, append-only) into trusted silver Delta tables:
  type enforcement, deduplication on business keys, referential checks,
  and data-quality rules with a quarantine table for rejected rows.

Silver rules implemented:
  - Cast dates / numerics / booleans; unparseable -> quarantine.
  - Deduplicate: providers by provider_id (latest effective_date wins);
    encounters by encounter_id; claims by claim_id (latest submitted wins).
  - DQ: claim_status in {Paid, Denied, Pending, PartiallyPaid};
    paid_amount >= 0 and <= billed_amount; provider_id present;
    encounter provider must exist in silver_providers.
  - Quarantine: silver_quarantine_claims / silver_quarantine_encounters
    with _dq_failure_reason so nothing is silently dropped.

Shift-left data quality: validation gates live here, upstream of gold
and Power BI, so invalid records never reach a report.
"""

from __future__ import annotations

try:
    from pyspark.sql import SparkSession, Window, functions as F
except ImportError:
    SparkSession = None  # type: ignore
    Window = None  # type: ignore
    F = None  # type: ignore


VALID_CLAIM_STATUSES = ["Paid", "Denied", "Pending", "PartiallyPaid"]


def get_spark():
    if SparkSession is None:
        raise RuntimeError("PySpark is not available in this environment.")
    return SparkSession.builder.appName("02_silver_transform").getOrCreate()


def dedup_latest(df, key_cols: list[str], order_col: str):
    """Keep the latest row per business key (deterministic tie-break)."""
    window = Window.partitionBy(*key_cols).orderBy(
        F.col(order_col).desc_nulls_last(), F.col("_ingested_at").desc_nulls_last()
    )
    return (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def build_silver_providers(spark) -> None:
    bronze = spark.table("bronze_providers")
    typed = (
        bronze.withColumn("effective_date", F.to_date("effective_date"))
        .withColumn("is_active", F.col("is_active").cast("boolean"))
        .withColumn("provider_id", F.trim("provider_id"))
        .withColumn("_layer", F.lit("silver"))
        .withColumn("_silver_processed_at", F.current_timestamp())
    )
    clean = dedup_latest(typed, ["provider_id"], "effective_date")
    clean = clean.filter(F.col("provider_id").isNotNull() & (F.col("provider_id") != ""))
    (
        clean.write.format("delta").mode("overwrite")
        .option("overwriteSchema", "true").saveAsTable("silver_providers")
    )
    print(f"silver_providers: {clean.count():,} rows")


def build_silver_encounters(spark) -> None:
    bronze = spark.table("bronze_encounters")
    providers = spark.table("silver_providers").select("provider_id")

    typed = (
        bronze.withColumn("encounter_date", F.to_date("encounter_date"))
        .withColumn("length_of_stay_days", F.col("length_of_stay_days").cast("int"))
        .withColumn("provider_id", F.trim("provider_id"))
        .withColumn("_layer", F.lit("silver"))
        .withColumn("_silver_processed_at", F.current_timestamp())
    )
    deduped = dedup_latest(typed, ["encounter_id"], "encounter_date")

    # DQ gate 1: provider present and known (left-anti join finds orphans).
    orphans = deduped.join(providers, on="provider_id", how="left_anti")
    valid = deduped.join(providers, on="provider_id", how="inner")

    quarantine = orphans.withColumn(
        "_dq_failure_reason", F.lit("provider_id missing or not in silver_providers")
    )
    (
        valid.write.format("delta").mode("overwrite")
        .option("overwriteSchema", "true").saveAsTable("silver_encounters")
    )
    (
        quarantine.write.format("delta").mode("overwrite")
        .option("overwriteSchema", "true").saveAsTable("silver_quarantine_encounters")
    )
    print(f"silver_encounters: {valid.count():,} rows | quarantined: {quarantine.count():,}")


def build_silver_claims(spark) -> None:
    bronze = spark.table("bronze_claims")
    providers = spark.table("silver_providers").select("provider_id")

    typed = (
        bronze.withColumn("claim_submitted_date", F.to_date("claim_submitted_date"))
        .withColumn("billed_amount", F.col("billed_amount").cast("decimal(18,2)"))
        .withColumn("paid_amount", F.col("paid_amount").cast("decimal(18,2)"))
        .withColumn("provider_id", F.trim("provider_id"))
        .withColumn("_layer", F.lit("silver"))
        .withColumn("_silver_processed_at", F.current_timestamp())
    )
    deduped = dedup_latest(typed, ["claim_id"], "claim_submitted_date")

    # DQ gates (each failure gets a named reason; first match wins).
    flagged = deduped.withColumn(
        "_dq_failure_reason",
        F.when(~F.col("claim_status").isin(VALID_CLAIM_STATUSES),
               F.lit("invalid claim_status"))
        .when(F.col("paid_amount") < 0, F.lit("negative paid_amount"))
        .when(F.col("paid_amount") > F.col("billed_amount"),
              F.lit("paid_amount exceeds billed_amount"))
        .when(F.col("billed_amount").isNull(), F.lit("billed_amount unparseable"))
        .when(F.col("claim_submitted_date").isNull(),
              F.lit("claim_submitted_date unparseable"))
        .otherwise(F.lit(None)),
    )
    valid = flagged.filter(F.col("_dq_failure_reason").isNull()).drop("_dq_failure_reason")
    quarantine = flagged.filter(F.col("_dq_failure_reason").isNotNull())

    # Referential gate: provider must exist in silver_providers.
    orphan_claims = valid.join(providers, on="provider_id", how="left_anti").withColumn(
        "_dq_failure_reason", F.lit("provider_id not in silver_providers")
    )
    valid = valid.join(providers, on="provider_id", how="inner")
    quarantine = quarantine.unionByName(orphan_claims, allowMissingColumns=True)

    (
        valid.write.format("delta").mode("overwrite")
        .option("overwriteSchema", "true").saveAsTable("silver_claims")
    )
    (
        quarantine.write.format("delta").mode("overwrite")
        .option("overwriteSchema", "true").saveAsTable("silver_quarantine_claims")
    )
    print(f"silver_claims: {valid.count():,} rows | quarantined: {quarantine.count():,}")


def dq_summary(spark) -> None:
    """Print a compact DQ scorecard — capture this for the portfolio."""
    for table in ["silver_providers", "silver_encounters", "silver_claims",
                  "silver_quarantine_encounters", "silver_quarantine_claims"]:
        print(f"{table}: {spark.table(table).count():,} rows")
    print("Quarantine reasons (claims):")
    spark.table("silver_quarantine_claims").groupBy("_dq_failure_reason").count().show(truncate=False)


def main() -> None:
    spark = get_spark()
    build_silver_providers(spark)
    build_silver_encounters(spark)
    build_silver_claims(spark)
    dq_summary(spark)
    print("Silver transform complete. Next: run 03_gold_aggregates.")


if __name__ == "__main__":
    main()
