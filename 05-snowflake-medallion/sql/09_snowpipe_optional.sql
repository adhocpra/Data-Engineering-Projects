-- =====================================================================
-- 09_snowpipe_optional.sql — Snowpipe (documented, optional)
--
-- Snowpipe is Snowflake's continuous file-ingestion service: files
-- landing in a stage are loaded within about a minute, billed per
-- file processed rather than by warehouse time. It is the Snowflake
-- counterpart of Databricks Auto Loader.
--
-- This project runs end-to-end WITHOUT Snowpipe (internal stage +
-- COPY INTO), because auto-ingest needs a cloud bucket + event
-- notifications. The DDL below shows the production pattern for an
-- S3 external stage. It is commented out — enable it only if you
-- create your own S3 bucket and storage integration.
-- =====================================================================

/*
-- 1) Storage integration (run as ACCOUNTADMIN, once per AWS account)
CREATE STORAGE INTEGRATION S3_INT
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::<account-id>:role/snowflake-role'
  STORAGE_ALLOWED_LOCATIONS = ('s3://<your-bucket>/claims/');

DESC STORAGE INTEGRATION S3_INT;
-- Use STORAGE_AWS_IAM_USER_ARN + STORAGE_AWS_EXTERNAL_ID to update
-- the AWS IAM role trust policy.

-- 2) External stage
CREATE STAGE RAW.S3_CLAIMS_STAGE
  STORAGE_INTEGRATION = S3_INT
  URL = 's3://<your-bucket>/claims/'
  FILE_FORMAT = RAW.CSV_FORMAT;

-- 3) Pipe with auto-ingest (S3 event notification -> SQS queue)
CREATE PIPE RAW.CLAIMS_PIPE
  AUTO_INGEST = TRUE
AS
COPY INTO RAW.RAW_CLAIMS (
  claim_id, member_id, provider_id, service_date, diagnosis_code,
  diagnosis_desc, procedure_code, procedure_desc, billed_amount,
  allowed_amount, paid_amount, claim_status, received_date, _source_file
)
FROM (
  SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13,
         METADATA$FILENAME
  FROM @RAW.S3_CLAIMS_STAGE
);

-- 4) Wire the S3 bucket event notification to the pipe's SQS queue:
SHOW PIPES LIKE 'CLAIMS_PIPE';
-- Copy the notification_channel value into the S3 bucket's
-- event notification (ObjectCreated -> SQS queue).

-- 5) Monitor
SELECT SYSTEM$PIPE_STATUS('RAW.CLAIMS_PIPE');
SELECT *
FROM TABLE(INFORMATION_SCHEMA.COPY_HISTORY(
  TABLE_NAME => 'RAW_CLAIMS',
  START_TIME => DATEADD(HOUR, -24, CURRENT_TIMESTAMP())
));
*/

-- When to choose Snowpipe over COPY INTO + tasks:
--   * Files arrive continuously and near-real-time latency matters.
--   * You want serverless ingestion without keeping a warehouse warm.
-- When COPY INTO + stream/task is enough (this project):
--   * Batch files on a schedule, full control over load timing,
--     and load-history/idempotency handled by COPY INTO itself.
SELECT 'Snowpipe notes are documentation only — nothing to run here.' AS status;
