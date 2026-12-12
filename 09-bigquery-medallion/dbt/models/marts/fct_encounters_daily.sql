{{ config(
    materialized='table',
    partition_by={
        'field': 'service_date',
        'data_type': 'date',
        'granularity': 'month'
    },
    cluster_by=['encounter_type'],
    require_partition_filter=true
) }}

-- Aggregate mart: daily encounter + claim rollup for BI dashboards.
-- Pre-aggregating keeps dashboard queries small (fewer bytes scanned).
select
    e.service_date,
    e.encounter_type,
    count(distinct e.encounter_id)              as encounters,
    count(distinct c.claim_id)                  as claims,
    coalesce(sum(c.billed_amount), 0)           as billed_amount,
    coalesce(sum(c.paid_amount), 0)             as paid_amount,
    safe_divide(
        countif(c.is_denied),
        nullif(count(distinct c.claim_id), 0)
    )                                           as denial_rate
from {{ ref('stg_encounters') }} e
left join {{ ref('int_claim_encounter') }} c
    on e.encounter_id = c.encounter_id
group by e.service_date, e.encounter_type
