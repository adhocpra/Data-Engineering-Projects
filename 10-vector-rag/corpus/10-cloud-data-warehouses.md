---
title: Cloud Data Warehouses
topic: platforms
---
# Cloud Data Warehouses
Cloud data warehouses such as Snowflake, BigQuery, and Amazon Redshift separate storage from compute, so each scales independently. You pay for storage by volume and compute by time or by query, which makes cost management an engineering discipline rather than an afterthought.
## Cost and performance levers
Cluster or partition tables on the columns queries filter by, so the engine scans less data. Right-size compute: an oversized warehouse finishes fast but burns credits on every query. Use result caching for repeated dashboard queries, set auto-suspend aggressively, and tag workloads so cost can be attributed to teams. Materialize expensive joins once instead of paying for them in every dashboard refresh.
## Lakehouse convergence
The lakehouse pattern runs warehouse-style SQL directly on open formats like Delta Lake and Apache Iceberg in object storage, governed by a catalog such as Unity Catalog. It keeps one copy of data for both BI and machine learning instead of duplicating into separate systems.
