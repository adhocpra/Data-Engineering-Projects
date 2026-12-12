-- =====================================================================
-- 05_dq_checks.sql — Data-quality checks (shift-left validation)
--
-- Philosophy: validate at the RAW boundary so invalid records are
-- caught before they reach curated models and reports. Each check
-- returns PASS/FAIL with the offending-row count. The generator
-- deliberately planted defects; every FAIL below is expected on the
-- initial load and proves the checks work.
-- =====================================================================

USE ROLE DEVELOPER_ROLE;
USE WAREHOUSE HEALTHCARE_WH;
USE DATABASE HEALTHCARE_DB;

WITH checks AS (
  -- 1. Duplicate claim IDs in RAW (3 planted)
  SELECT 'no_duplicate_claim_ids' AS check_name,
         COUNT(*) AS failing_rows
  FROM (
    SELECT claim_id FROM RAW.RAW_CLAIMS
    GROUP BY claim_id HAVING COUNT(*) > 1
  )

  UNION ALL
  -- 2. Claims with missing member_id (2 planted)
  SELECT 'claims_have_member_id', COUNT(*)
  FROM RAW.RAW_CLAIMS
  WHERE member_id IS NULL OR TRIM(member_id) = ''

  UNION ALL
  -- 3. Negative billed amounts (1 planted)
  SELECT 'billed_amount_non_negative', COUNT(*)
  FROM RAW.RAW_CLAIMS
  WHERE TRY_TO_NUMBER(billed_amount) < 0

  UNION ALL
  -- 4. Paid amount greater than billed amount (1 planted)
  SELECT 'paid_not_greater_than_billed', COUNT(*)
  FROM RAW.RAW_CLAIMS
  WHERE TRY_TO_NUMBER(paid_amount) > TRY_TO_NUMBER(billed_amount)

  UNION ALL
  -- 5. Future service dates (1 planted)
  SELECT 'service_date_not_in_future', COUNT(*)
  FROM RAW.RAW_CLAIMS
  WHERE TRY_TO_DATE(service_date) > CURRENT_DATE()

  UNION ALL
  -- 6. Orphan provider references (1 planted: P9999)
  SELECT 'claims_provider_exists', COUNT(*)
  FROM RAW.RAW_CLAIMS c
  LEFT JOIN RAW.RAW_PROVIDERS p ON c.provider_id = p.provider_id
  WHERE p.provider_id IS NULL

  UNION ALL
  -- 7. Orphan member references
  SELECT 'claims_member_exists', COUNT(*)
  FROM RAW.RAW_CLAIMS c
  LEFT JOIN RAW.RAW_MEMBERS m ON c.member_id = m.member_id
  WHERE c.member_id IS NOT NULL AND TRIM(c.member_id) <> ''
    AND m.member_id IS NULL

  UNION ALL
  -- 8. Claim status within the accepted value set
  SELECT 'claim_status_valid', COUNT(*)
  FROM RAW.RAW_CLAIMS
  WHERE claim_status NOT IN ('PAID', 'PENDING', 'DENIED')

  UNION ALL
  -- 9. Unparseable dates (type-safety at the boundary)
  SELECT 'service_date_parseable', COUNT(*)
  FROM RAW.RAW_CLAIMS
  WHERE TRY_TO_DATE(service_date) IS NULL

  UNION ALL
  -- 10. Event JSON has the required keys
  SELECT 'events_have_required_keys', COUNT(*)
  FROM RAW.RAW_CLAIM_EVENTS
  WHERE event_data:event_id IS NULL
     OR event_data:claim_id IS NULL
     OR event_data:event_type IS NULL
)
SELECT
  check_name,
  failing_rows,
  CASE WHEN failing_rows = 0 THEN 'PASS' ELSE 'FAIL' END AS result
FROM checks
ORDER BY result DESC, check_name;

-- ---------- Quarantine view: rows that must not reach curated --------
CREATE OR REPLACE VIEW STAGING.VW_CLAIMS_QUARANTINE AS
SELECT
  c.*,
  CASE
    WHEN c.member_id IS NULL OR TRIM(c.member_id) = '' THEN 'missing_member_id'
    WHEN TRY_TO_NUMBER(c.billed_amount) < 0 THEN 'negative_billed_amount'
    WHEN TRY_TO_NUMBER(c.paid_amount) > TRY_TO_NUMBER(c.billed_amount)
      THEN 'paid_exceeds_billed'
    WHEN TRY_TO_DATE(c.service_date) > CURRENT_DATE() THEN 'future_service_date'
    WHEN p.provider_id IS NULL THEN 'unknown_provider'
    ELSE 'other'
  END AS quarantine_reason
FROM RAW.RAW_CLAIMS c
LEFT JOIN RAW.RAW_PROVIDERS p ON c.provider_id = p.provider_id
WHERE c.member_id IS NULL OR TRIM(c.member_id) = ''
   OR TRY_TO_NUMBER(c.billed_amount) < 0
   OR TRY_TO_NUMBER(c.paid_amount) > TRY_TO_NUMBER(c.billed_amount)
   OR TRY_TO_DATE(c.service_date) > CURRENT_DATE()
   OR p.provider_id IS NULL;

SELECT quarantine_reason, COUNT(*) AS rows_quarantined
FROM STAGING.VW_CLAIMS_QUARANTINE
GROUP BY quarantine_reason
ORDER BY rows_quarantined DESC;

-- Expected on initial load: 6 quarantined rows
-- (2 missing_member_id, 1 negative_billed_amount, 1 paid_exceeds_billed,
--  1 future_service_date, 1 unknown_provider).
