-- =====================================================================
-- Scheduled-query payloads (BigQuery scheduled queries run ONE SQL
-- statement on a cron schedule — see RUNBOOK.md for the click-by-click
-- setup). Two lightweight jobs cover this project's daily refresh
-- without any orchestrator infrastructure.
-- =====================================================================

-- JOB A (daily 06:00): refresh the daily rollup table.
-- Schedule as: destination table marts.fct_encounters_daily, WRITE_TRUNCATE.
-- (In the dbt flow this table is a dbt model; the scheduled-query version
--  shows the same logic running natively in BigQuery.)
SELECT
  e.service_date,
  e.encounter_type,
  COUNT(DISTINCT e.encounter_id) AS encounters,
  COUNT(DISTINCT c.claim_id)     AS claims,
  COALESCE(SUM(c.billed_amount), 0) AS billed_amount,
  COALESCE(SUM(c.paid_amount), 0)   AS paid_amount
FROM `YOUR_GCP_PROJECT_ID.staging.stg_encounters` e
LEFT JOIN `YOUR_GCP_PROJECT_ID.staging.stg_claims` c
  ON e.encounter_id = c.encounter_id
GROUP BY e.service_date, e.encounter_type;

-- JOB B (daily 06:30): DQ gate — write violations to a quarantine table.
-- Schedule as: destination table marts.dq_quarantine, WRITE_APPEND,
-- partitioned by run_date. Alerting: point a Looker Studio / email
-- check at "rows added today > 0".
SELECT
  CURRENT_DATE() AS run_date,
  claim_id,
  'paid_exceeds_billed' AS rule,
  billed_amount,
  paid_amount
FROM `YOUR_GCP_PROJECT_ID.staging.stg_claims`
WHERE paid_amount > billed_amount;
