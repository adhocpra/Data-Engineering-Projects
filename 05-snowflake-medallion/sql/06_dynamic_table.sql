-- =====================================================================
-- 06_dynamic_table.sql — Dynamic table demo (declarative ELT)
--
-- A dynamic table keeps a query result continuously refreshed within a
-- target lag — Snowflake's declarative alternative to hand-written
-- stream + task + MERGE pipelines for derived data. Here it maintains
-- a monthly claims aggregate off the staging table.
--
-- Requires the warehouse to run refreshes; with TARGET_LAG = '1 hour'
-- and an X-Small warehouse the credit cost is minimal. The table can
-- be suspended any time (see bottom).
-- =====================================================================

USE ROLE DEVELOPER_ROLE;
USE WAREHOUSE HEALTHCARE_WH;
USE DATABASE HEALTHCARE_DB;

CREATE OR REPLACE DYNAMIC TABLE CURATED.DT_CLAIMS_MONTHLY
  TARGET_LAG = '1 hour'
  WAREHOUSE = HEALTHCARE_WH
AS
SELECT
  DATE_TRUNC('month', service_date) AS service_month,
  claim_status,
  COUNT(*)                          AS claim_count,
  SUM(billed_amount)                AS total_billed,
  SUM(allowed_amount)               AS total_allowed,
  SUM(paid_amount)                  AS total_paid
FROM STAGING.STG_CLAIMS_INCREMENTAL
WHERE service_date IS NOT NULL
GROUP BY service_month, claim_status;

-- Check refresh state (initial refresh runs on creation)
SELECT *
FROM TABLE(INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY(
  NAME => 'HEALTHCARE_DB.CURATED.DT_CLAIMS_MONTHLY'
))
ORDER BY REFRESH_END_TIME DESC
LIMIT 5;

SELECT *
FROM CURATED.DT_CLAIMS_MONTHLY
ORDER BY service_month, claim_status;

-- Cost control: suspend automatic refresh when not demoing
-- ALTER DYNAMIC TABLE CURATED.DT_CLAIMS_MONTHLY SUSPEND;
-- ALTER DYNAMIC TABLE CURATED.DT_CLAIMS_MONTHLY RESUME;
