-- Custom data-quality test (singular test):
-- a paid claim must never pay out more than was billed.
-- The generator plants exactly 5 violations, so this test is EXPECTED to
-- fail on the raw synthetic data until those rows are quarantined —
-- that failure is the point: it proves the gate catches bad money rows
-- before they reach a report. See RUNBOOK.md "Expected test results".
-- A dbt singular test passes when it returns zero rows.
select
    claim_id,
    billed_amount,
    paid_amount,
    paid_amount - billed_amount as overpayment
from {{ ref('stg_claims') }}
where paid_amount > billed_amount
