-- =====================================================================
-- 04_streams_tasks.sql — Incremental loads with streams + tasks
--
-- Pattern: a stream on RAW_CLAIMS captures new rows (CDC); a task
-- runs every 5 minutes but only fires when the stream has data, and
-- MERGEs the new claims into STAGING.STG_CLAIMS_INCREMENTAL.
--
-- Demo flow:
--   1. Run this file (creates stream, staging table, task; seeds the
--      staging table with the initial load).
--   2. Upload claims_batch2.csv to the stage and COPY it into RAW_CLAIMS
--      (commands at the bottom of this file).
--   3. Watch the task pick the new rows up within 5 minutes, or run
--      EXECUTE TASK to fire it immediately.
-- =====================================================================

USE ROLE DEVELOPER_ROLE;
USE WAREHOUSE HEALTHCARE_WH;
USE DATABASE HEALTHCARE_DB;

-- ---------- Staging target (typed, deduplicated claims) --------------
CREATE OR REPLACE TABLE STAGING.STG_CLAIMS_INCREMENTAL (
  claim_id       VARCHAR,
  member_id      VARCHAR,
  provider_id    VARCHAR,
  service_date   DATE,
  diagnosis_code VARCHAR,
  procedure_code VARCHAR,
  billed_amount  NUMBER(12,2),
  allowed_amount NUMBER(12,2),
  paid_amount    NUMBER(12,2),
  claim_status   VARCHAR,
  received_date  DATE,
  _loaded_at     TIMESTAMP_NTZ
);

-- Seed the staging table from the initial RAW load (typed + deduped)
INSERT INTO STAGING.STG_CLAIMS_INCREMENTAL
SELECT
  claim_id,
  member_id,
  provider_id,
  TRY_TO_DATE(service_date),
  diagnosis_code,
  procedure_code,
  TRY_TO_NUMBER(billed_amount, 12, 2),
  TRY_TO_NUMBER(allowed_amount, 12, 2),
  TRY_TO_NUMBER(paid_amount, 12, 2),
  claim_status,
  TRY_TO_DATE(received_date),
  _loaded_at
FROM RAW.RAW_CLAIMS
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY claim_id ORDER BY _loaded_at DESC
) = 1;

-- ---------- Stream on the RAW table -----------------------------------
-- Created AFTER the seed insert so the stream only sees future loads.
CREATE OR REPLACE STREAM RAW.RAW_CLAIMS_STREAM
  ON TABLE RAW.RAW_CLAIMS
  COMMENT = 'CDC stream: new claim rows awaiting staging merge';

-- ---------- Task: merge new stream rows into staging ------------------
CREATE OR REPLACE TASK STAGING.TASK_MERGE_CLAIMS
  WAREHOUSE = HEALTHCARE_WH
  SCHEDULE = '5 MINUTE'
  WHEN SYSTEM$STREAM_HAS_DATA('HEALTHCARE_DB.RAW.RAW_CLAIMS_STREAM')
AS
MERGE INTO STAGING.STG_CLAIMS_INCREMENTAL AS tgt
USING (
  SELECT
    claim_id, member_id, provider_id,
    TRY_TO_DATE(service_date)            AS service_date,
    diagnosis_code, procedure_code,
    TRY_TO_NUMBER(billed_amount, 12, 2)  AS billed_amount,
    TRY_TO_NUMBER(allowed_amount, 12, 2) AS allowed_amount,
    TRY_TO_NUMBER(paid_amount, 12, 2)    AS paid_amount,
    claim_status,
    TRY_TO_DATE(received_date)           AS received_date,
    _loaded_at
  FROM RAW.RAW_CLAIMS_STREAM
  WHERE METADATA$ACTION = 'INSERT'
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY claim_id ORDER BY _loaded_at DESC
  ) = 1
) AS src
ON tgt.claim_id = src.claim_id
WHEN MATCHED THEN UPDATE SET
  tgt.member_id      = src.member_id,
  tgt.provider_id    = src.provider_id,
  tgt.service_date   = src.service_date,
  tgt.diagnosis_code = src.diagnosis_code,
  tgt.procedure_code = src.procedure_code,
  tgt.billed_amount  = src.billed_amount,
  tgt.allowed_amount = src.allowed_amount,
  tgt.paid_amount    = src.paid_amount,
  tgt.claim_status   = src.claim_status,
  tgt.received_date  = src.received_date,
  tgt._loaded_at     = src._loaded_at
WHEN NOT MATCHED THEN INSERT (
  claim_id, member_id, provider_id, service_date, diagnosis_code,
  procedure_code, billed_amount, allowed_amount, paid_amount,
  claim_status, received_date, _loaded_at
) VALUES (
  src.claim_id, src.member_id, src.provider_id, src.service_date,
  src.diagnosis_code, src.procedure_code, src.billed_amount,
  src.allowed_amount, src.paid_amount, src.claim_status,
  src.received_date, src._loaded_at
);

-- Tasks are created suspended; resume to activate the schedule.
ALTER TASK STAGING.TASK_MERGE_CLAIMS RESUME;

SELECT 'Stream + task ready. Staging seeded with initial claims.' AS status;
SELECT COUNT(*) AS staging_rows FROM STAGING.STG_CLAIMS_INCREMENTAL;

-- =====================================================================
-- DEMO: incremental batch
-- 1) Upload claims_batch2.csv to @RAW.RAW_STAGE (UI or SnowSQL PUT).
-- 2) Run the COPY below.
-- 3) Either wait <= 5 minutes or run:  EXECUTE TASK STAGING.TASK_MERGE_CLAIMS;
-- 4) Check: SELECT COUNT(*) FROM STAGING.STG_CLAIMS_INCREMENTAL;
--    Expected growth: +400 rows.
-- =====================================================================

/*
USE SCHEMA RAW;

COPY INTO RAW_CLAIMS (
  claim_id, member_id, provider_id, service_date, diagnosis_code,
  diagnosis_desc, procedure_code, procedure_desc, billed_amount,
  allowed_amount, paid_amount, claim_status, received_date, _source_file
)
FROM (
  SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13,
         METADATA$FILENAME
  FROM @RAW_STAGE/claims_batch2.csv
)
FILE_FORMAT = (FORMAT_NAME = CSV_FORMAT)
ON_ERROR = 'ABORT_STATEMENT';

-- Is there data waiting in the stream?
SELECT SYSTEM$STREAM_HAS_DATA('HEALTHCARE_DB.RAW.RAW_CLAIMS_STREAM') AS stream_has_data;

-- Fire the task now instead of waiting for the schedule
EXECUTE TASK STAGING.TASK_MERGE_CLAIMS;

-- Task run history
SELECT *
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
  TASK_NAME => 'TASK_MERGE_CLAIMS',
  SCHEDULED_TIME_RANGE_START => DATEADD(HOUR, -1, CURRENT_TIMESTAMP())
))
ORDER BY SCHEDULED_TIME DESC;

SELECT COUNT(*) AS staging_rows_after_batch2
FROM STAGING.STG_CLAIMS_INCREMENTAL;
*/
