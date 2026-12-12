-- =====================================================================
-- Cost guardrails: BigQuery on-demand pricing bills by BYTES SCANNED.
-- These four patterns keep a sandbox project inside the free tier
-- (1 TB of query processing per month is free on-demand; storage has
-- its own 10 GB free tier). Replace YOUR_GCP_PROJECT_ID throughout.
-- =====================================================================

-- 1) DRY RUN before any expensive query: BigQuery validates the SQL and
--    reports the estimated bytes processed without running (or billing) it.
--    CLI equivalent:  bq query --dry_run --use_legacy_sql=false '...'
--    In the console, the same estimate appears in the query validator.

-- 2) PARTITION PRUNING: always filter on the partition column.
--    This scans only the June 2025 partition(s):
SELECT payer, SUM(paid_amount) AS paid
FROM `YOUR_GCP_PROJECT_ID.marts.fct_claims`
WHERE service_date BETWEEN DATE '2025-06-01' AND DATE '2025-06-30'
GROUP BY payer;

--    Because fct_claims was built with require_partition_filter = true,
--    the same query WITHOUT the service_date filter is rejected outright
--    instead of silently scanning (and billing) the whole table.

-- 3) CLUSTER PRUNING: filtering on cluster columns (provider_id, payer)
--    lets BigQuery skip blocks inside the partitions it does scan:
SELECT claim_id, paid_amount
FROM `YOUR_GCP_PROJECT_ID.marts.fct_claims`
WHERE service_date >= DATE '2025-06-01'
  AND provider_id = 'P00042';

-- 4) BYTES-BILLED CAPS: set maximum_bytes_billed per query (console:
--    Query settings > Advanced > Maximum bytes billed) or globally for
--    dbt in profiles.yml (already set to 1 GB there). A query that would
--    exceed the cap fails instead of billing.
--    Project-level safety net: Billing > Budgets & alerts (see RUNBOOK).

-- 5) AUDIT what past queries actually scanned (INFORMATION_SCHEMA):
SELECT
  job_id,
  user_email,
  total_bytes_processed,
  total_bytes_billed,
  creation_time
FROM `YOUR_GCP_PROJECT_ID.region-us.INFORMATION_SCHEMA.JOBS_BY_PROJECT`
WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
ORDER BY total_bytes_billed DESC
LIMIT 20;
