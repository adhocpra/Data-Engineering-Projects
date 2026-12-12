-- =====================================================================
-- 02_ddl.sql — File formats, internal stage, RAW (bronze) tables
-- Run as DEVELOPER_ROLE after 01_setup.sql.
-- =====================================================================

USE ROLE DEVELOPER_ROLE;
USE WAREHOUSE HEALTHCARE_WH;
USE DATABASE HEALTHCARE_DB;
USE SCHEMA RAW;

-- ---------- File formats ---------------------------------------------
CREATE OR REPLACE FILE FORMAT CSV_FORMAT
  TYPE = CSV
  FIELD_DELIMITER = ','
  SKIP_HEADER = 1
  FIELD_OPTIONALLY_ENCLOSED_BY = '"'
  NULL_IF = ('', 'NULL', 'null')
  EMPTY_FIELD_AS_NULL = TRUE
  COMMENT = 'CSV with header row';

CREATE OR REPLACE FILE FORMAT JSON_FORMAT
  TYPE = JSON
  STRIP_OUTER_ARRAY = FALSE
  COMMENT = 'Newline-delimited JSON';

-- ---------- Internal stage (no cloud credentials needed) -------------
CREATE OR REPLACE STAGE RAW_STAGE
  FILE_FORMAT = CSV_FORMAT
  COMMENT = 'Internal stage for project file uploads';

-- ---------- RAW tables: land everything as-is ------------------------
-- Load metadata columns (_loaded_at, _source_file) mirror the bronze
-- pattern: never mutate raw data, always know where a row came from.

CREATE OR REPLACE TABLE RAW_MEMBERS (
  member_id       VARCHAR,
  first_name      VARCHAR,
  last_name       VARCHAR,
  date_of_birth   VARCHAR,
  gender          VARCHAR,
  state           VARCHAR,
  plan_type       VARCHAR,
  enrollment_date VARCHAR,
  _loaded_at      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
  _source_file    VARCHAR
);

CREATE OR REPLACE TABLE RAW_PROVIDERS (
  provider_id   VARCHAR,
  provider_name VARCHAR,
  specialty     VARCHAR,
  state         VARCHAR,
  in_network    VARCHAR,
  _loaded_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
  _source_file  VARCHAR
);

CREATE OR REPLACE TABLE RAW_CLAIMS (
  claim_id       VARCHAR,
  member_id      VARCHAR,
  provider_id    VARCHAR,
  service_date   VARCHAR,
  diagnosis_code VARCHAR,
  diagnosis_desc VARCHAR,
  procedure_code VARCHAR,
  procedure_desc VARCHAR,
  billed_amount  VARCHAR,
  allowed_amount VARCHAR,
  paid_amount    VARCHAR,
  claim_status   VARCHAR,
  received_date  VARCHAR,
  _loaded_at     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
  _source_file   VARCHAR
);

-- Semi-structured landing table for claim events (VARIANT demo)
CREATE OR REPLACE TABLE RAW_CLAIM_EVENTS (
  event_data   VARIANT,
  _loaded_at   TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
  _source_file VARCHAR
);

SELECT 'DDL complete: formats, stage, RAW tables ready.' AS status;
