---
title: Medallion Architecture
topic: architecture
---
# Medallion Architecture
The medallion architecture organizes a lakehouse into bronze, silver, and gold layers. Bronze holds raw data exactly as it arrived from source systems, with ingestion metadata such as load timestamp and source file name. Silver holds cleaned, deduplicated, conformed data with enforced schemas and data quality checks applied. Gold holds business-ready aggregates, dimensional models, and feature tables shaped for reporting and consumption.
## Why layering matters
Each layer has a clear contract. Bronze guarantees replayability: if a downstream transformation has a bug, you can rebuild silver and gold from bronze without re-extracting from source systems. Silver guarantees trust: records that fail validation are quarantined rather than silently passed through. Gold guarantees performance and semantics: analysts query modeled tables instead of re-deriving business logic in every report.
## Practical rules
Never let consumers read bronze directly. Promote data layer by layer with explicit validation gates between layers. Keep bronze append-only and immutable. In silver, enforce primary keys, handle late-arriving records, and standardize types and naming. In gold, model for the question being asked, document every metric definition, and version breaking changes.
