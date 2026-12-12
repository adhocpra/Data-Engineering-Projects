-- =====================================================================
-- 07_clone_timetravel.sql — Zero-copy cloning + Time Travel demo
--
-- Zero-copy clones share underlying micro-partitions: creating a dev
-- copy of production data is instant and costs no extra storage until
-- rows diverge. Time Travel queries data as it was at a past point
-- (retention: 1 day on Standard edition, up to 90 days on Enterprise).
-- =====================================================================

USE ROLE DEVELOPER_ROLE;
USE WAREHOUSE HEALTHCARE_WH;
USE DATABASE HEALTHCARE_DB;

-- ---------- Zero-copy clone: dev copy of the staging table ------------
CREATE OR REPLACE TABLE STAGING.STG_CLAIMS_DEV
  CLONE STAGING.STG_CLAIMS_INCREMENTAL;

SELECT COUNT(*) AS dev_rows FROM STAGING.STG_CLAIMS_DEV;
-- Same row count as STG_CLAIMS_INCREMENTAL, created in seconds,
-- with no data copied.

-- Clone a whole schema for a dev environment
CREATE OR REPLACE SCHEMA CURATED_DEV CLONE CURATED;

SHOW TABLES IN SCHEMA CURATED_DEV;

-- ---------- Time Travel: recover from an accidental update ------------
-- 1) Note the current state
SELECT claim_status, COUNT(*) AS n
FROM STAGING.STG_CLAIMS_DEV
GROUP BY claim_status
ORDER BY claim_status;

-- 2) Simulate a bad bulk update (on the DEV clone only)
UPDATE STAGING.STG_CLAIMS_DEV
SET claim_status = 'PAID'
WHERE claim_status = 'DENIED';

SELECT claim_status, COUNT(*) AS n
FROM STAGING.STG_CLAIMS_DEV
GROUP BY claim_status
ORDER BY claim_status;
-- DENIED rows are gone from the current view.

-- 3) Query the table as it was 5 minutes ago
SELECT claim_status, COUNT(*) AS n
FROM STAGING.STG_CLAIMS_DEV AT (OFFSET => -300)
GROUP BY claim_status
ORDER BY claim_status;
-- DENIED rows are visible again — nothing was lost.

-- 4) Restore the pre-update state into a recovery table
CREATE OR REPLACE TABLE STAGING.STG_CLAIMS_RECOVERED AS
SELECT * FROM STAGING.STG_CLAIMS_DEV AT (OFFSET => -300);

SELECT COUNT(*) AS recovered_denied_rows
FROM STAGING.STG_CLAIMS_RECOVERED
WHERE claim_status = 'DENIED';

-- 5) UNDROP demo: drop the dev clone, then bring it back
DROP TABLE STAGING.STG_CLAIMS_DEV;
UNDROP TABLE STAGING.STG_CLAIMS_DEV;

SELECT COUNT(*) AS rows_after_undrop FROM STAGING.STG_CLAIMS_DEV;

-- Cleanup of demo objects (optional; teardown removes everything)
-- DROP TABLE STAGING.STG_CLAIMS_RECOVERED;
-- DROP SCHEMA CURATED_DEV;
