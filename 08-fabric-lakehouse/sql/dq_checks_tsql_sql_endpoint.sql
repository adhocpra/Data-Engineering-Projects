-- DQ checks (T-SQL) — lakehouse SQL analytics endpoint
-- Author: Pravat Adhikari (GitHub: adhocpra)
-- Run in the SQL analytics endpoint query editor (or a Script activity).
-- The endpoint is read-only over Delta tables; these are assertion queries.
-- Each "violations" query should return 0. Capture results for the portfolio.

-- 1) Layer scorecard
SELECT 'silver_claims' AS table_name, COUNT(*) AS row_count FROM dbo.silver_claims
UNION ALL SELECT 'silver_quarantine_claims', COUNT(*) FROM dbo.silver_quarantine_claims
UNION ALL SELECT 'gold_fact_claims', COUNT(*) FROM dbo.gold_fact_claims
UNION ALL SELECT 'gold_dim_provider', COUNT(*) FROM dbo.gold_dim_provider;

-- 2) Invalid statuses in silver (expect 0)
SELECT COUNT(*) AS violations
FROM dbo.silver_claims
WHERE claim_status NOT IN ('Paid','Denied','Pending','PartiallyPaid');

-- 3) Paid amount rules (expect 0)
SELECT COUNT(*) AS violations
FROM dbo.silver_claims
WHERE paid_amount < 0 OR paid_amount > billed_amount;

-- 4) Duplicate claim keys (expect 0)
SELECT COUNT(*) AS duplicate_keys
FROM (SELECT claim_id FROM dbo.silver_claims GROUP BY claim_id HAVING COUNT(*) > 1) d;

-- 5) Orphan providers in gold fact (expect 0)
SELECT COUNT(*) AS orphans
FROM dbo.gold_fact_claims f
LEFT JOIN dbo.gold_dim_provider p ON f.provider_id = p.provider_id
WHERE p.provider_id IS NULL;

-- 6) Reconciliation: silver vs gold fact counts (expect 0)
SELECT (SELECT COUNT(*) FROM dbo.silver_claims)
     - (SELECT COUNT(*) FROM dbo.gold_fact_claims) AS row_diff;

-- 7) Top denied providers (report-ready check)
SELECT TOP 10 provider_id, provider_name, specialty,
       SUM(claim_count) AS claims, SUM(denied_count) AS denied,
       CAST(SUM(denied_count) * 1.0 / SUM(claim_count) AS DECIMAL(5,4)) AS denial_rate
FROM dbo.gold_agg_provider_monthly
GROUP BY provider_id, provider_name, specialty
ORDER BY denial_rate DESC;

-- Optional stored procedure wrapper for the pipeline Script activity:
-- CREATE PROCEDURE dbo.usp_run_dq_checks AS
-- BEGIN
--   IF EXISTS (SELECT 1 FROM dbo.silver_claims WHERE paid_amount < 0)
--     THROW 50001, 'DQ failure: negative paid_amount in silver_claims', 1;
--   IF EXISTS (SELECT 1 FROM dbo.silver_claims
--              WHERE claim_status NOT IN ('Paid','Denied','Pending','PartiallyPaid'))
--     THROW 50002, 'DQ failure: invalid claim_status in silver_claims', 1;
-- END;
