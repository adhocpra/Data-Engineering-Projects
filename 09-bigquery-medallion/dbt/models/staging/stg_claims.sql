{{ config(materialized='view') }}

-- Staging: claims
-- Jobs: (1) dedup re-delivered claim rows keeping the latest ingested_at,
--       (2) cast strings to proper types, (3) normalise payer casing/whitespace.
with source as (
    select * from {{ source('raw', 'raw_claims') }}
),

deduped as (
    select *
    from source
    qualify row_number() over (
        partition by claim_id
        order by ingested_at desc
    ) = 1
),

cleaned as (
    select
        claim_id,
        encounter_id,
        provider_id,
        -- Normalise messy payer values like '  aetna ' -> 'Aetna'
        initcap(trim(payer))                       as payer,
        procedure_code,
        cast(service_date as date)                 as service_date,
        cast(submitted_date as date)               as submitted_date,
        lower(trim(claim_status))                  as claim_status,
        cast(billed_amount as numeric)             as billed_amount,
        cast(paid_amount as numeric)               as paid_amount,
        cast(ingested_at as timestamp)             as ingested_at
    from deduped
    where claim_id is not null
)

select * from cleaned
