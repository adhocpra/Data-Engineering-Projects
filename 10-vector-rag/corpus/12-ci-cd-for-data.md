---
title: CI/CD for Data Pipelines
topic: engineering
---
# CI/CD for Data Pipelines
Data pipelines are software and deserve the same engineering discipline: version control, automated tests, code review, and staged deployment. CI runs linting, unit tests, and data tests on every pull request. CD promotes the same artifact through dev, staging, and production instead of editing production jobs by hand.
## What to test
Unit-test transformation logic on small synthetic inputs, including edge cases like null keys and duplicate records. Run dbt tests and schema contracts in CI so a breaking change fails before merge. Test idempotency explicitly: run the job twice and assert the output is unchanged. Contract tests between producers and consumers catch schema drift at the boundary where it is cheapest to fix.
## Environments and rollback
Each environment gets its own catalog or schema namespace and its own credentials, provisioned by infrastructure as code. Deployments are versioned, and rollback means redeploying the previous version and replaying affected partitions from bronze, not hand-editing tables.
