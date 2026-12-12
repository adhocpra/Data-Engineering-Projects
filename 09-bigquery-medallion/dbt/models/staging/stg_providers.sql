{{ config(materialized='view') }}

-- Staging: providers (current-state view of the raw directory).
-- History is tracked separately by snapshots/snap_providers.sql.
select
    provider_id,
    trim(provider_name)              as provider_name,
    initcap(trim(specialty))         as specialty,
    upper(trim(state))               as state,
    cast(is_active as bool)          as is_active,
    cast(updated_at as timestamp)    as updated_at
from {{ source('raw', 'raw_providers') }}
where provider_id is not null
