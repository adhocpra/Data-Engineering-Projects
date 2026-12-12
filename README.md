# Data Engineering Projects

Real, mid-level data engineering projects by Pravat Adhikari — each one
built end to end, runnable, and demo-ready. Python, SQL, PySpark, Databricks,
Delta Lake, dbt, Airflow, AWS, Azure, Snowflake, Kafka, Terraform,
Microsoft Fabric, BigQuery.

## Projects

### 01 — ETL Finance Pipeline
Python + SQL batch ETL/ELT pipeline. Ingests financial transactions,
validates them at the gate (completeness, uniqueness, validity, freshness),
transforms to USD, and loads an analytics-ready warehouse with a monthly
summary. Fails the load on bad data instead of warning and carrying on.

- Folder: `01-etl-finance-pipeline/`
- Run: `pip install -r requirements.txt && python etl.py`
- Verified: 100,000 rows loaded, 4/4 quality checks pass, 24 months, $683,018,592.38 total
- Tests: `pytest tests/` — 9 passed

### 02 — PySpark Medallion Pipeline
PySpark Bronze → Silver → Gold, reusing Project 1's transactions.
Delta Lake on Databricks; Parquet locally (see the project README for why).
Same 4 gate checks at Bronze and Silver — fail the load, don't warn and
carry on. Gold monthly summary matches Project 1 exactly.

- Folder: `02-pyspark-delta-medallion/`
- Run: `pip install -r requirements.txt && python medallion.py parquet`
- Verified: Bronze 100,000 rows, Silver 100,000 rows, Gold 24 months, Gold total $683,018,592.38

### 03 — dbt + Airflow Orchestration
Scheduled dbt models over 100,000 financial transactions, orchestrated by a
daily Airflow DAG. Staging → intermediate → marts (fact table + monthly
summary), with 11 generic tests and a singular test that the invalid-row
share stays below 5%. The dataset deliberately contains ~1.5% bad rows, so
the tests have something real to catch.

- Folder: `03-dbt-airflow/`
- Run: `python scripts/load_raw.py && cd dbt_project && dbt build --profiles-dir .`
- DAG: `dags/finance_pipeline_daily` — validated with Airflow 2.10.5 (`airflow dags list`)
- Verified: `dbt build` PASS=15, 98,032 clean rows, 24 months, $13,281,468.08 total

### 04 — Hospital Price Transparency
Real CMS machine-readable files from 10 hospitals, normalized to one schema —
5.2M rows scanned, 8 procedures compared. Same MRI brain costs 2.2× in cash
within Oklahoma; a metabolic panel spans 38× across hospitals.

- Folder: `04-hospital-price-transparency/`
- Stack: Python, DuckDB, pytest, data quality checks

### 05 — Snowflake Healthcare Claims Medallion
Medallion pipeline on Snowflake: synthetic healthcare claims landed with
COPY INTO, validated shift-left, transformed with dbt, kept fresh with
streams, tasks, and a dynamic table — behind least-privilege RBAC and a
resource monitor that caps spend.

- Folder: `05-snowflake-medallion/`
- Stack: Snowflake, dbt, Python, SQL
- Status: code-complete; runbook-verified (see project RUNBOOK)

### 06 — Kafka + Spark Structured Streaming
Real-time claim-event stream: Python producer → Kafka → Spark Structured
Streaming → Delta medallion tables. Watermarking, deduplication, schema
evolution, and a dead-letter path for malformed records.

- Folder: `06-kafka-streaming/`
- Stack: Kafka, PySpark, Delta Lake, Docker
- Verified: fallback run reconciles exactly — 625 deliveries → 582 silver
  rows, 25 duplicates dropped, 18 dead-lettered, 13 gold hourly rows

### 07 — Terraform AWS Data Pipeline
Infrastructure as code for an AWS data pipeline: S3 data-lake zones,
least-privilege IAM, a Glue transform job, and Redshift Serverless —
composed from reusable modules with remote-state guidance.

- Folder: `07-terraform-aws-pipeline/`
- Stack: Terraform, AWS (S3, IAM, Glue, Redshift Serverless)
- Verified: `terraform fmt -check` and `terraform validate` pass

### 08 — Microsoft Fabric Lakehouse
Medallion lakehouse on Microsoft Fabric: Data Factory ingestion, PySpark
notebooks (bronze → silver → gold), OneLake shortcuts, and a Direct Lake
Power BI semantic model.

- Folder: `08-fabric-lakehouse/`
- Stack: Microsoft Fabric, PySpark, Data Factory, Power BI
- Status: code-complete; runbook-verified (see project RUNBOOK)

### 09 — BigQuery + dbt Medallion
Medallion warehouse on BigQuery with dbt: partitioned/clustered marts,
incremental MERGE fact, Type-2 provider snapshot, dbt tests including
custom data-quality gates, and cost guardrails (partition filters,
bytes-billed caps).

- Folder: `09-bigquery-medallion/`
- Stack: BigQuery, dbt, Python, SQL
- Status: code-complete; runbook-verified (see project RUNBOOK)

### 10 — Vector Search / RAG Knowledge Base
Retrieval-augmented search over a data-engineering knowledge base:
heading-aware chunking, embeddings, vector store (pgvector / local),
FastAPI retrieval API with cited answers, and a labeled evaluation set.

- Folder: `10-vector-rag/`
- Stack: Python, FastAPI, pgvector, sentence-transformers
- Verified: Recall@3 1.000, MRR 0.978 on 23 labeled questions (TF-IDF path)

## CI

Every push runs Project 1 (`python etl.py` + `pytest`) and Project 3
(`dbt build`) in GitHub Actions — see `.github/workflows/ci.yml`.
