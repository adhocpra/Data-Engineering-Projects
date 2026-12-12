{{ config(materialized='ephemeral') }}

-- Intermediate: claim enriched with its encounter + derived measures.
-- Ephemeral: inlined into marts, no physical table (keeps storage at zero
-- for a layer that only exists to share join logic).
select
    c.claim_id,
    c.encounter_id,
    c.provider_id,
    c.payer,
    c.procedure_code,
    c.service_date,
    c.submitted_date,
    c.claim_status,
    c.billed_amount,
    c.paid_amount,
    e.patient_id,
    e.encounter_type,
    e.diagnosis_code,
    -- Derived measures used by the marts and DQ checks
    date_diff(c.submitted_date, c.service_date, day)        as days_to_submit,
    safe_divide(c.paid_amount, c.billed_amount)             as paid_ratio,
    c.billed_amount - c.paid_amount                         as write_off_amount,
    (c.claim_status = 'denied')                             as is_denied,
    (c.paid_amount > c.billed_amount)                       as paid_exceeds_billed
from {{ ref('stg_claims') }} c
left join {{ ref('stg_encounters') }} e
    on c.encounter_id = e.encounter_id
