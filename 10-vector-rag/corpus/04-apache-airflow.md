---
title: Apache Airflow
topic: orchestration
---
# Apache Airflow
Apache Airflow is a workflow orchestrator. You define a DAG, a directed acyclic graph of tasks with dependencies, and Airflow schedules it, retries failures, and records every run. Airflow is an orchestrator, not a compute engine: tasks should trigger work in systems like Spark, dbt, or a warehouse rather than doing heavy processing inside the scheduler.
## Designing reliable DAGs
Make every task idempotent so retries and backfills are safe. Use the logical date (data interval) for partitioning instead of wall-clock time, so a backfill for last Tuesday writes last Tuesday's partition. Set retries with exponential backoff for transient failures, alert on final failure, and keep tasks small enough that a failure isolates to one step.
## Backfills and SLAs
Backfill support is where Airflow earns its keep: rerunning a date range replays each interval in order. Set SLAs on critical tasks so a late pipeline pages someone before stakeholders notice stale dashboards. Test DAGs with unit tests for structure and dry runs for logic before they reach production schedules.
