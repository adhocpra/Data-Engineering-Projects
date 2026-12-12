-- =====================================================================
-- 03_load.sql — Load staged files into RAW tables with COPY INTO
--
-- BEFORE running this file, upload the generated files to the stage.
-- Option A (Snowsight UI): Data > Databases > HEALTHCARE_DB > RAW >
--   Stages > RAW_STAGE > "+ Files" > select members.csv, providers.csv,
--   claims.csv, claim_events.json.
-- Option B (SnowSQL):  PUT file://<path>/members.csv @RAW_STAGE;
--   (repeat per file; add AUTO_COMPRESS=FALSE to keep names clean)
--
-- COPY INTO is idempotent per file by default: Snowflake tracks loaded
-- files for 64 days and skips re-loading the same file unless FORCE=TRUE.
-- =====================================================================

USE ROLE DEVELOPER_ROLE;
USE WAREHOUSE HEALTHCARE_WH;
USE DATABASE HEALTHCARE_DB;
USE SCHEMA RAW;

-- Confirm the files are on the stage
LIST @RAW_STAGE;

-- ---------- Members ---------------------------------------------------
COPY INTO RAW_MEMBERS (
  member_id, first_name, last_name, date_of_birth, gender, state,
  plan_type, enrollment_date, _source_file
)
FROM (
  SELECT $1, $2, $3, $4, $5, $6, $7, $8, METADATA$FILENAME
  FROM @RAW_STAGE/members.csv
)
FILE_FORMAT = (FORMAT_NAME = CSV_FORMAT)
ON_ERROR = 'ABORT_STATEMENT';

-- ---------- Providers -------------------------------------------------
COPY INTO RAW_PROVIDERS (
  provider_id, provider_name, specialty, state, in_network, _source_file
)
FROM (
  SELECT $1, $2, $3, $4, $5, METADATA$FILENAME
  FROM @RAW_STAGE/providers.csv
)
FILE_FORMAT = (FORMAT_NAME = CSV_FORMAT)
ON_ERROR = 'ABORT_STATEMENT';

-- ---------- Claims (initial load) -------------------------------------
COPY INTO RAW_CLAIMS (
  claim_id, member_id, provider_id, service_date, diagnosis_code,
  diagnosis_desc, procedure_code, procedure_desc, billed_amount,
  allowed_amount, paid_amount, claim_status, received_date, _source_file
)
FROM (
  SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13,
         METADATA$FILENAME
  FROM @RAW_STAGE/claims.csv
)
FILE_FORMAT = (FORMAT_NAME = CSV_FORMAT)
ON_ERROR = 'ABORT_STATEMENT';

-- ---------- Claim events (JSON -> VARIANT) -----------------------------
COPY INTO RAW_CLAIM_EVENTS (event_data, _source_file)
FROM (
  SELECT $1, METADATA$FILENAME
  FROM @RAW_STAGE/claim_events.json
)
FILE_FORMAT = (FORMAT_NAME = JSON_FORMAT)
ON_ERROR = 'ABORT_STATEMENT';

-- ---------- Verify row counts ------------------------------------------
SELECT 'RAW_MEMBERS'      AS table_name, COUNT(*) AS rows_loaded FROM RAW_MEMBERS
UNION ALL
SELECT 'RAW_PROVIDERS', COUNT(*) FROM RAW_PROVIDERS
UNION ALL
SELECT 'RAW_CLAIMS', COUNT(*) FROM RAW_CLAIMS
UNION ALL
SELECT 'RAW_CLAIM_EVENTS', COUNT(*) FROM RAW_CLAIM_EVENTS;

-- Expected: 500 members, 80 providers, 5,003 claims
-- (5,000 + 3 intentional duplicates), 2,000 events.

-- ---------- Peek at the semi-structured data ---------------------------
SELECT
  event_data:event_id::STRING      AS event_id,
  event_data:claim_id::STRING      AS claim_id,
  event_data:event_type::STRING    AS event_type,
  event_data:payload:channel::STRING AS channel,
  event_data:payload:priority::STRING AS priority
FROM RAW_CLAIM_EVENTS
LIMIT 10;
