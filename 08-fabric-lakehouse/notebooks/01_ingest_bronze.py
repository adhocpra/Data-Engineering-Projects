"""
01_ingest_bronze — Fabric Lakehouse medallion ingest
Author: Pravat Adhikari (GitHub: adhocpra)

Purpose:
  Land raw synthetic CSVs into the lakehouse Files area (bronze landing),
  then register bronze Delta tables with ingest metadata. Bronze is
  append-only and schema-on-read tolerant: no business rules here.

Fabric notes:
  - Attach the lakehouse `lh_healthcare_medallion` to this notebook
    (Notebook > Lakehouse explorer > Add lakehouse).
  - In Fabric, the default lakehouse mounts at /lakehouse/default.
  - Files land under Files/bronze/<dataset>/ ; tables under Tables/.
  - `notebookutils` is available in Fabric notebooks by default.
  - Locally (outside Fabric) this file is importable for linting; the
    SparkSession creation is guarded so `py_compile` passes anywhere.

Run order: 01 -> 02 -> 03 (or via the Data Factory pipeline).
"""

from __future__ import annotations

# --- Fabric runtime imports (available in Fabric; guarded for local lint) ---
try:
    from pyspark.sql import SparkSession, functions as F
    from pyspark.sql.types import StringType, StructField, StructType
except ImportError:  # local py_compile / CI without Spark
    SparkSession = None  # type: ignore
    F = None  # type: ignore

try:
    import notebookutils  # Fabric-only
except ImportError:
    notebookutils = None  # type: ignore


LAKEHOUSE_FILES = "/lakehouse/default/Files"
BRONZE_LANDING = f"{LAKEHOUSE_FILES}/bronze"

DATASETS = {
    "providers": {
        "landing_path": f"{BRONZE_LANDING}/providers/providers.csv",
        "bronze_table": "bronze_providers",
    },
    "encounters": {
        "landing_path": f"{BRONZE_LANDING}/encounters/encounters.csv",
        "bronze_table": "bronze_encounters",
    },
    "claims": {
        "landing_path": f"{BRONZE_LANDING}/claims/claims.csv",
        "bronze_table": "bronze_claims",
    },
}


def get_spark():
    """Return the Fabric-provided SparkSession (or build one locally)."""
    if SparkSession is None:
        raise RuntimeError("PySpark is not available in this environment.")
    return SparkSession.builder.appName("01_ingest_bronze").getOrCreate()


def add_ingest_metadata(df, source_file: str, batch_id: str):
    """Append bronze audit columns. Bronze keeps raw values as strings."""
    return (
        df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.lit(source_file))
        .withColumn("_ingest_batch_id", F.lit(batch_id))
        .withColumn("_layer", F.lit("bronze"))
    )


def ingest_dataset(spark, name: str, cfg: dict, batch_id: str) -> int:
    """Read one CSV from Files landing and write an append-only bronze Delta table."""
    print(f"[{name}] reading {cfg['landing_path']}")
    df = (
        spark.read.option("header", "true")
        .option("inferSchema", "false")  # bronze: everything string, enforce in silver
        .csv(cfg["landing_path"])
    )
    df = add_ingest_metadata(df, cfg["landing_path"], batch_id)
    count = df.count()
    print(f"[{name}] rows read: {count:,}")

    # Fabric lakehouse tables: saveAsTable writes Delta under Tables/.
    (
        df.write.format("delta")
        .mode("append")
        .saveAsTable(cfg["bronze_table"])
    )
    print(f"[{name}] appended to Delta table {cfg['bronze_table']}")
    return count


def main() -> None:
    spark = get_spark()

    # One batch id per run so silver dedup / lineage can trace the load.
    batch_id = (
        notebookutils.runtime.context.get("currentRunId", "local-run")
        if notebookutils is not None
        else "local-run"
    )

    # In Fabric you can also verify landing files exist first:
    #   display(notebookutils.fs.ls(BRONZE_LANDING))
    total = 0
    for name, cfg in DATASETS.items():
        total += ingest_dataset(spark, name, cfg, batch_id)

    print(f"Bronze ingest complete. Total rows appended: {total:,}")
    print("Next: run 02_silver_transform.")


if __name__ == "__main__":
    main()
