-- DQ checks (Spark SQL) — run in a Fabric notebook cell or Spark SQL endpoint
-- Author: Pravat Adhikari (GitHub: adhocpra)
-- Purpose: prove silver/gold quality after 02_silver_transform and 03_gold_aggregates.
-- Each query should return 0 violations (or the expected quarantine counts).

-- 1) Row-count scorecard across layers
SELECT 'bronze_claims' AS table_name, COUNT(*) AS row_count FROM bronze_claims
UNION ALL SELECT 'silver_claims', COUNT(*) FROM silver_claims
UNION ALL SELECT 'silver_quarantine_claims', COUNT(*) FROM silver_quarantine_claims
UNION ALL SELECT 'gold_fact_claims', COUNT(*) FROM gold_fact_claims;

-- 2) Quarantine reasons (expect >0 rows: generator injects failures on purpose)
SELECT _dq_failure_reason, COUNT(*) AS failures
FROM silver_quarantine_claims
GROUP BY _dq_failure_reason
ORDER BY failures DESC;

-- 3) No invalid claim statuses survive into silver (expect 0)
SELECT COUNT(*) AS violations
FROM silver_claims
WHERE claim_status NOT IN ('Paid', 'Denied', 'Pending', 'PartiallyPaid');

-- 4) No negative or over-billed payments in silver (expect 0)
SELECT COUNT(*) AS violations
FROM silver_claims
WHERE paid_amount < 0 OR paid_amount > billed_amount;

-- 5) No duplicate business keys in silver (expect 0)
SELECT COUNT(*) AS duplicate_keys
FROM (SELECT claim_id FROM silver_claims GROUP BY claim_id HAVING COUNT(*) > 1) d;

-- 6) Referential integrity: every silver claim has a known provider (expect 0)
SELECT COUNT(*) AS orphans
FROM silver_claims c
LEFT JOIN silver_providers p ON c.provider_id = p.provider_id
WHERE p.provider_id IS NULL;

-- 7) Gold fact reconciles to silver (expect 0 difference)
SELECT
  (SELECT COUNT(*) FROM silver_claims) - (SELECT COUNT(*) FROM gold_fact_claims) AS row_diff;

-- 8) Denial-rate sanity by month (for the portfolio screenshot)
SELECT year_month, claim_count, denied_count,
       ROUND(denial_rate * 100, 2) AS denial_rate_pct,
       total_billed, total_paid
FROM gold_agg_diagnosis_monthly
ORDER BY year_month, diagnosis_code
LIMIT 20;
