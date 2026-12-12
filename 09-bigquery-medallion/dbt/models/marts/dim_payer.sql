{{ config(materialized='table') }}

-- Dimension: payer (small conformed dimension derived from claims).
select
    farm_fingerprint(payer) as payer_key,
    payer                   as payer_name,
    case
        when payer in ('Medicare', 'Medicaid') then 'Government'
        else 'Commercial'
    end                     as payer_segment
from (select distinct payer from {{ ref('stg_claims') }})
