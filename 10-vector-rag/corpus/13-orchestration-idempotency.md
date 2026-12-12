---
title: Idempotent Pipelines and Backfills
topic: engineering
---
# Idempotent Pipelines and Backfills
An idempotent pipeline produces the same result whether it runs once or five times for the same input. Idempotency is what makes retries safe, backfills routine, and 3 a.m. incidents boring instead of catastrophic.
## How to achieve it
Write by partition: delete or replace the target partition for the logical date, then insert. Use MERGE on business keys for upserts instead of blind appends. Derive output deterministically from inputs, avoiding NOW() and random values in transformations. Track processed files or batches in a control table so a rerun skips completed work.
## Backfill discipline
A backfill replays history through current logic, usually to fix a bug or onboard a new source. Run backfills in bounded chunks, validate row counts and key metrics against the previous version, and keep the old version queryable until the new one is verified. Delta time travel makes that comparison straightforward.
