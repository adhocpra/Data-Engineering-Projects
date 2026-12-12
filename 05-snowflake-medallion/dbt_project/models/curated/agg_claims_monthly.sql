-- Gold: monthly claims summary for dashboards.
-- Mirrors the dynamic-table version in sql/06_dynamic_table.sql so the
-- two refresh patterns (dbt batch vs dynamic table) can be compared.

select
    service_month,
    claim_status,
    count(*)            as claim_count,
    sum(billed_amount)  as total_billed,
    sum(allowed_amount) as total_allowed,
    sum(paid_amount)    as total_paid,
    round(avg(submission_lag_days), 1) as avg_submission_lag_days
from {{ ref('fct_claims') }}
group by service_month, claim_status
