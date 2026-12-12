---
title: dbt
topic: transformation
---
# dbt
dbt (data build tool) lets analytics engineers build warehouse transformations as version-controlled SQL models with dependencies, tests, and documentation. Each model is a SELECT statement; dbt compiles the DAG, materializes models as tables or views, and runs tests against the results.
## Models, tests, and docs
Staging models clean one source each: rename columns, cast types, and filter junk. Intermediate models join and reshape. Marts expose business-ready facts and dimensions. Built-in tests check uniqueness, non-null keys, accepted values, and referential integrity; custom tests encode business rules. Documentation generated from the project shows lineage from source to mart, which makes impact analysis a graph query instead of guesswork.
## Incremental models
For large fact tables, incremental materialization processes only new or changed rows, usually keyed on an updated-at timestamp with a merge strategy. Incremental models demand care with late-arriving data and deletes; a periodic full refresh reconciles drift. In CI, dbt build runs models and tests together so a failing test blocks a bad deploy.
