{{ config(
    materialized='table',
    cluster_by=['specialty', 'state']
) }}

-- Dimension: provider (Type 2 history comes from the snapshot;
-- this dimension exposes the current row plus history columns for BI).
select
    farm_fingerprint(provider_id) as provider_key,
    provider_id,
    provider_name,
    specialty,
    state,
    is_active,
    dbt_valid_from                as valid_from,
    dbt_valid_to                  as valid_to,
    (dbt_valid_to is null)        as is_current
from {{ ref('snap_providers') }}
