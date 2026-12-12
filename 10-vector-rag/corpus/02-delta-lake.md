---
title: Delta Lake
topic: storage
---
# Delta Lake
Delta Lake is an open table format that adds ACID transactions, schema enforcement, and time travel on top of Parquet files in object storage. Every write creates a new version in the transaction log, so readers always see a consistent snapshot even while writers are active.
## Core capabilities
ACID transactions prevent partial writes from corrupting a table. Schema enforcement rejects writes that do not match the table schema, and schema evolution allows controlled additions of new columns. Time travel lets you query a table as of an earlier version or timestamp, which makes auditing and rollback straightforward. OPTIMIZE compacts small files, and Z-ORDER co-locates related data so queries skip more files.
## MERGE and upserts
Delta supports MERGE INTO for upserts: match incoming records on a business key, update matched rows, insert unmatched rows, and optionally delete rows that disappeared from the source. MERGE is the workhorse for change data capture pipelines and slowly changing dimensions. For large tables, partition pruning and file skipping matter more than raw compute; design partitions around the columns people actually filter on.
