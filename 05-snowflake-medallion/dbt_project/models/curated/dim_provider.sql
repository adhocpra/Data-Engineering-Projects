-- Gold: provider dimension.

select
    provider_id,
    provider_name,
    specialty,
    state,
    is_in_network
from {{ ref('stg_providers') }}
