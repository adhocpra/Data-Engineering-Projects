---
title: SQL Optimization
topic: sql
---
# SQL Optimization
SQL optimization starts with reading the execution plan, not guessing. Find the most expensive operator, usually a large scan or a shuffle-heavy join, and reduce the data it touches. Filter early, prune columns, and make sure join keys have matching types so the engine does not insert implicit casts.
## Window functions
Window functions compute rankings, running totals, and lag or lead values without collapsing rows. ROW_NUMBER with PARTITION BY and ORDER BY is the standard deduplication pattern: number rows within each business key and keep row one. QUALIFY in Snowflake and Databricks SQL filters window results directly; elsewhere wrap in a subquery.
## Patterns worth knowing
Anti-joins with NOT EXISTS find missing reference data. Conditional aggregation with SUM(CASE WHEN ...) pivots without dynamic SQL. Recursive CTEs traverse hierarchies. For repeated logic, materialize an intermediate table instead of recomputing a heavy CTE in every branch of a query.
