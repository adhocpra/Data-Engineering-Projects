---
title: Apache Spark and PySpark
topic: compute
---
# Apache Spark and PySpark
Apache Spark is a distributed compute engine for large-scale data processing. PySpark is its Python API. Spark splits data into partitions processed in parallel across executors, and uses lazy evaluation: transformations build a plan, and only an action such as write or count triggers execution.
## Transformations that matter
Filter early, select only needed columns, and push predicates down so less data moves across the network. Joins are the expensive operation: broadcast small dimension tables, and watch for skew when one key holds a disproportionate share of rows. Repartition before wide operations, cache only when a dataset is reused, and prefer native functions over Python UDFs because UDFs break Catalyst optimization and force row-by-row serialization.
## Operational habits
Read the Spark UI before adding compute. Shuffle spill, skewed tasks, and tiny files are the usual culprits. Write partitioned output deliberately, compact small files, and make jobs idempotent so a rerun after failure produces the same result instead of duplicates.
