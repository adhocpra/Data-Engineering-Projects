-- =====================================================================
-- 08_teardown.sql — Remove all project objects (stops all compute)
-- Run as ACCOUNTADMIN. Also use this if you want a clean re-run:
-- teardown, then start again from 01_setup.sql.
-- =====================================================================

USE ROLE ACCOUNTADMIN;

-- Suspend the task first so nothing fires during teardown
ALTER TASK IF EXISTS HEALTHCARE_DB.STAGING.TASK_MERGE_CLAIMS SUSPEND;

DROP DATABASE IF EXISTS HEALTHCARE_DB;
DROP WAREHOUSE IF EXISTS HEALTHCARE_WH;
DROP RESOURCE MONITOR IF EXISTS HEALTHCARE_RM;
DROP ROLE IF EXISTS DEVELOPER_ROLE;
DROP ROLE IF EXISTS ANALYST_ROLE;

SELECT 'Teardown complete. Trial account is clean; no compute running.' AS status;
