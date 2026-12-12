-- Custom data-quality test: no encounter may be dated in the future,
-- and no claim may be submitted before the service happened.
select
    encounter_id,
    service_date
from {{ ref('stg_encounters') }}
where service_date > current_date()

union all

select
    claim_id as encounter_id,
    service_date
from {{ ref('stg_claims') }}
where submitted_date < service_date
