{{ config(materialized='view') }}

-- Staging: encounters
-- Jobs: dedup on encounter_id, cast types, standardise encounter_type.
with source as (
    select * from {{ source('raw', 'raw_encounters') }}
),

deduped as (
    select *
    from source
    qualify row_number() over (
        partition by encounter_id
        order by ingested_at desc
    ) = 1
)

select
    encounter_id,
    patient_id,
    provider_id,
    lower(trim(encounter_type))   as encounter_type,
    cast(service_date as date)     as service_date,
    upper(trim(diagnosis_code))    as diagnosis_code,
    cast(ingested_at as timestamp) as ingested_at
from deduped
where encounter_id is not null
