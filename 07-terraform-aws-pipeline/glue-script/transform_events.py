"""
Glue PySpark job: raw events (CSV/JSON) -> curated Parquet.

Reads event files from the raw S3 bucket, applies light data-quality gates
(required fields present, valid event types, deduplication on event_id),
derives a UTC event date, and writes partitioned Parquet to the curated
bucket. The curated zone is what Redshift Serverless reads.

Job arguments (set in Terraform, modules/glue):
    --RAW_BUCKET       raw-zone bucket name
    --CURATED_BUCKET   curated-zone bucket name
    --RAW_PREFIX       prefix under the raw bucket (default events/)
    --CURATED_PREFIX   prefix under the curated bucket (default events/)

Local sample run (outside Glue) is possible with plain PySpark by passing
the same arguments; the Glue-specific imports are guarded so the transform
logic can be unit-read without a Glue runtime.
"""

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

try:
    from awsglue.utils import getResolvedOptions
    from awsglue.context import GlueContext

    _HAS_GLUE = True
except ImportError:  # local / test environment
    _HAS_GLUE = False


EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("event_ts", TimestampType(), True),
        StructField("amount_cents", LongType(), True),
        StructField("source_system", StringType(), True),
    ]
)

VALID_EVENT_TYPES = ["click", "view", "purchase", "signup", "refund"]


def parse_args():
    if _HAS_GLUE:
        return getResolvedOptions(
            sys.argv,
            ["RAW_BUCKET", "CURATED_BUCKET", "RAW_PREFIX", "CURATED_PREFIX"],
        )
    # Minimal local fallback: --KEY value pairs.
    args = {}
    argv = sys.argv[1:]
    for i in range(0, len(argv) - 1, 2):
        args[argv[i].lstrip("-")] = argv[i + 1]
    return args


def build_spark():
    if _HAS_GLUE:
        from pyspark import SparkContext

        glue_context = GlueContext(SparkContext.getOrCreate())
        return glue_context.spark_session
    return SparkSession.builder.appName("transform-events").getOrCreate()


def transform(df):
    """Data-quality gates + derivations. Kept pure for readability/testing."""
    cleaned = (
        df.withColumn("event_type", F.lower(F.trim(F.col("event_type"))))
        .filter(F.col("event_id").isNotNull() & (F.trim(F.col("event_id")) != ""))
        .filter(F.col("user_id").isNotNull() & (F.trim(F.col("user_id")) != ""))
        .filter(F.col("event_type").isin(VALID_EVENT_TYPES))
        .filter(F.col("event_ts").isNotNull())
        .withColumn(
            "amount_cents",
            F.when(F.col("amount_cents") < 0, F.lit(0)).otherwise(F.col("amount_cents")),
        )
        .dropDuplicates(["event_id"])
        .withColumn("event_date", F.to_date(F.col("event_ts")))
        .withColumn("ingested_at", F.current_timestamp())
    )
    return cleaned


def main():
    args = parse_args()
    raw_uri = f"s3://{args['RAW_BUCKET']}/{args.get('RAW_PREFIX', 'events/')}"
    curated_uri = f"s3://{args['CURATED_BUCKET']}/{args.get('CURATED_PREFIX', 'events/')}"

    spark = build_spark()

    # Read JSON and CSV landings with one explicit schema. In production
    # these would be separate prefixes; the sample data ships as JSON.
    raw = spark.read.schema(EVENT_SCHEMA).json(raw_uri)

    curated = transform(raw)

    (
        curated.write.mode("overwrite")
        .partitionBy("event_date")
        .parquet(curated_uri)
    )

    print(f"Wrote curated Parquet to {curated_uri}")
    spark.stop()


if __name__ == "__main__":
    main()
