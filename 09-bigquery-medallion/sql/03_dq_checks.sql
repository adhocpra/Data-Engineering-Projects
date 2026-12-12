-- =====================================================================
-- Standalone data-quality checks (the same checks dbt runs as tests,
-- written as plain SQL so they can be scheduled or run ad hoc).
-- Replace YOUR_GCP_PROJECT_ID. Each query should return 0 rows / 0 count
-- on clean data; the paid>billed check intentionally returns 5 rows on
-- the synthetic extract (planted violations).
-- =====================================================================

-- DQ1: duplicate claim_ids surviving staging (dedup regression guard)
SELECT claim_id, COUNT(*) AS copies
FROM `YOUR_GCP_PROJECT_ID.staging.stg_claims`
GROUP BY claim_id
HAVING COUNT(*) > 1;

-- DQ2: orphan claims (encounter_id with no encounter)
SELECT c.claim_id, c.encounter_id
FROM `YOUR_GCP_PROJECT_ID.staging.stg_claims` c
LEFT JOIN `YOUR_GCP_PROJECT_ID.staging.stg_encounters` e
  ON c.encounter_id = e.encounter_id
WHERE e.encounter_id IS NULL;

-- DQ3: paid exceeds billed (expect 5 rows on the synthetic data)
SELECT claim_id, billed_amount, paid_amount
FROM `YOUR_GCP_PROJECT_ID.staging.stg_claims`
WHERE paid_amount > billed_amount;

-- DQ4: freshness — latest ingested_at per raw table
SELECT 'raw_claims' AS tbl, MAX(ingested_at) AS latest FROM `YOUR_GCP_PROJECT_ID.raw.raw_claims`
UNION ALL
SELECT 'raw_encounters', MAX(ingested_at) FROM `YOUR_GCP_PROJECT_ID.raw.raw_encounters`;

-- DQ5: mart reconciliation — fact totals vs staging totals
SELECT
  (SELECT SUM(paid_amount) FROM `YOUR_GCP_PROJECT_ID.staging.stg_claims`) AS staging_paid,
  (SELECT SUM(paid_amount) FROM `YOUR_GCP_PROJECT_ID.marts.fct_claims`
    WHERE service_date >= DATE '2024-01-01') AS mart_paid;
