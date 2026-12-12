---
title: Data Quality and Shift-Left Validation
topic: quality
---
# Data Quality and Shift-Left Validation
Data quality work decides whether a record is fit to enter the system, and the cheapest place to decide is upstream, at ingestion. Shift-left data quality means validation gates run before data reaches reports, so invalid records never reach a dashboard or a regulatory filing.
## What to validate
Check schema conformance, required-field completeness, referential integrity against reference data, value ranges, and freshness of each delivery. Volume checks catch truncated files: if a source that normally sends two million rows sends two thousand, something broke upstream. Distribution checks catch silent corruption, such as a column suddenly arriving as all nulls after a source deploy.
## Quarantine, do not drop
Failed records go to a quarantine table with the failure reason, the raw payload, and the batch identifier. Quarantine preserves evidence for the source team and lets you replay fixed records after a correction. Publish quality metrics per source system, alert on threshold breaches, and treat a rising quarantine rate as an incident, not a statistic.
