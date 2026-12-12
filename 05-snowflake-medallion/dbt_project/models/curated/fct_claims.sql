-- Gold: claim fact table (valid claims only), clustered by service
-- month so date-filtered reporting scans prune micro-partitions.

{{ config(cluster_by=['service_month']) }}

select
    c.claim_id,
    c.member_id,
    c.provider_id,
    c.service_date,
    date_trunc('month', c.service_date) as service_month,
    c.diagnosis_code,
    c.procedure_code,
    c.billed_amount,
    c.allowed_amount,
    c.paid_amount,
    c.billed_amount - c.allowed_amount  as contractual_adjustment,
    c.allowed_amount - c.paid_amount    as member_responsibility,
    c.claim_status,
    c.received_date,
    datediff(day, c.service_date, c.received_date) as submission_lag_days
from {{ ref('stg_claims') }} c
where c.is_valid
