-- =====================================================================
-- 01_setup.sql — Roles, warehouse, database, schemas, cost guardrails
-- Run as ACCOUNTADMIN (the trial account's first user has this role).
-- Least-privilege design: day-to-day work happens as DEVELOPER_ROLE,
-- read-only reporting as ANALYST_ROLE. SYSADMIN is never used directly
-- for project objects.
-- =====================================================================

USE ROLE ACCOUNTADMIN;

-- ---------- Roles ----------------------------------------------------
CREATE ROLE IF NOT EXISTS DEVELOPER_ROLE
  COMMENT = 'Owns and builds pipeline objects in HEALTHCARE_DB';
CREATE ROLE IF NOT EXISTS ANALYST_ROLE
  COMMENT = 'Read-only access to curated layer';

-- Grant the roles to the current user so the project is runnable solo.
SET my_user = (SELECT CURRENT_USER());
GRANT ROLE DEVELOPER_ROLE TO USER IDENTIFIER($my_user);
GRANT ROLE ANALYST_ROLE   TO USER IDENTIFIER($my_user);

-- ---------- Resource monitor (cost guardrail) ------------------------
CREATE RESOURCE MONITOR IF NOT EXISTS HEALTHCARE_RM
  WITH CREDIT_QUOTA = 50
       FREQUENCY = MONTHLY
       START_TIMESTAMP = IMMEDIATELY
       TRIGGERS ON 75 PERCENT DO NOTIFY
                ON 90 PERCENT DO SUSPEND
                ON 100 PERCENT DO SUSPEND_IMMEDIATE;

-- ---------- Warehouse (X-Small, aggressive auto-suspend) -------------
CREATE WAREHOUSE IF NOT EXISTS HEALTHCARE_WH
  WAREHOUSE_SIZE = 'XSMALL'
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE
  RESOURCE_MONITOR = HEALTHCARE_RM
  COMMENT = 'Project warehouse — X-Small, suspends after 60s idle';

GRANT USAGE, OPERATE ON WAREHOUSE HEALTHCARE_WH TO ROLE DEVELOPER_ROLE;
GRANT USAGE ON WAREHOUSE HEALTHCARE_WH TO ROLE ANALYST_ROLE;

-- ---------- Database + medallion schemas -----------------------------
CREATE DATABASE IF NOT EXISTS HEALTHCARE_DB
  COMMENT = 'Synthetic healthcare claims medallion project (no real PHI)';

CREATE SCHEMA IF NOT EXISTS HEALTHCARE_DB.RAW
  COMMENT = 'Bronze: data as landed from files';
CREATE SCHEMA IF NOT EXISTS HEALTHCARE_DB.STAGING
  COMMENT = 'Silver: cleaned, typed, deduplicated';
CREATE SCHEMA IF NOT EXISTS HEALTHCARE_DB.CURATED
  COMMENT = 'Gold: dimensional models for reporting';

-- ---------- Ownership & grants ---------------------------------------
GRANT OWNERSHIP ON DATABASE HEALTHCARE_DB TO ROLE DEVELOPER_ROLE COPY CURRENT GRANTS;
GRANT OWNERSHIP ON SCHEMA HEALTHCARE_DB.RAW     TO ROLE DEVELOPER_ROLE COPY CURRENT GRANTS;
GRANT OWNERSHIP ON SCHEMA HEALTHCARE_DB.STAGING TO ROLE DEVELOPER_ROLE COPY CURRENT GRANTS;
GRANT OWNERSHIP ON SCHEMA HEALTHCARE_DB.CURATED TO ROLE DEVELOPER_ROLE COPY CURRENT GRANTS;

GRANT USAGE ON DATABASE HEALTHCARE_DB TO ROLE ANALYST_ROLE;
GRANT USAGE ON SCHEMA HEALTHCARE_DB.CURATED TO ROLE ANALYST_ROLE;
GRANT SELECT ON ALL TABLES IN SCHEMA HEALTHCARE_DB.CURATED TO ROLE ANALYST_ROLE;
GRANT SELECT ON FUTURE TABLES IN SCHEMA HEALTHCARE_DB.CURATED TO ROLE ANALYST_ROLE;
GRANT SELECT ON ALL VIEWS IN SCHEMA HEALTHCARE_DB.CURATED TO ROLE ANALYST_ROLE;
GRANT SELECT ON FUTURE VIEWS IN SCHEMA HEALTHCARE_DB.CURATED TO ROLE ANALYST_ROLE;

-- ---------- Switch to the working role -------------------------------
USE ROLE DEVELOPER_ROLE;
USE WAREHOUSE HEALTHCARE_WH;
USE DATABASE HEALTHCARE_DB;

SELECT 'Setup complete: roles, warehouse, database, schemas ready.' AS status;
