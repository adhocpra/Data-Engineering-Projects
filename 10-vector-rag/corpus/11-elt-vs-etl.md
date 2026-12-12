---
title: ELT versus ETL
topic: architecture
---
# ELT versus ETL
ETL transforms data before loading it into the target system; ELT loads raw data first and transforms it inside the target platform. Cloud warehouses and lakehouses made ELT the default because their compute is elastic and cheap relative to maintaining a separate transformation tier.
## When each fits
ELT wins when the target platform has strong SQL compute, when you want raw data preserved for replay and audit, and when transformation logic benefits from version control and testing in tools like dbt. ETL still fits when data must be masked or filtered before it lands anywhere, when source extraction needs heavy reshaping to be transportable, or when regulatory rules require transformation before storage.
## The practical answer
Most modern pipelines are hybrid: light standardization and masking at ingestion, then ELT transformations inside the lakehouse. The deciding question is where validation happens. Whatever the pattern, raw data should be preserved somewhere replayable, and transformations should be tested code, not point-and-click state.
