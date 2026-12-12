-- Silver: typed, deduplicated claims with quality flags.
-- Invalid rows are flagged (is_valid = false) rather than silently
-- dropped, so the quarantine logic stays auditable. Curated models
-- filter to valid rows; the flags prove shift-left validation.

with claims as (
    select
        claim_id,
        nullif(trim(member_id), '')        as member_id,
        provider_id,
        try_to_date(service_date)          as service_date,
        diagnosis_code,
        diagnosis_desc,
        procedure_code,
        procedure_desc,
        try_to_number(billed_amount, 12, 2)  as billed_amount,
        try_to_number(allowed_amount, 12, 2) as allowed_amount,
        try_to_number(paid_amount, 12, 2)    as paid_amount,
        upper(trim(claim_status))          as claim_status,
        try_to_date(received_date)         as received_date,
        _loaded_at,
        _source_file
    from {{ source('raw', 'raw_claims') }}
    qualify row_number() over (
        partition by claim_id order by _loaded_at desc
    ) = 1
),

providers as (
    select provider_id from {{ source('raw', 'raw_providers') }}
)

select
    c.*,
    case
        when c.member_id is null then 'missing_member_id'
        when c.billed_amount < 0 then 'negative_billed_amount'
        when c.paid_amount > c.billed_amount then 'paid_exceeds_billed'
        when c.service_date > current_date() then 'future_service_date'
        when p.provider_id is null then 'unknown_provider'
        else null
    end as invalid_reason,
    (case
        when c.member_id is null then false
        when c.billed_amount < 0 then false
        when c.paid_amount > c.billed_amount then false
        when c.service_date > current_date() then false
        when p.provider_id is null then false
        else true
    end) as is_valid
from claims c
left join providers p
    on c.provider_id = p.provider_id
