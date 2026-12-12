-- Silver: typed provider records (one row per provider).

select
    provider_id,
    trim(provider_name)                    as provider_name,
    initcap(trim(specialty))               as specialty,
    upper(trim(state))                     as state,
    case when upper(trim(in_network)) = 'Y' then true else false end
                                           as is_in_network,
    _loaded_at
from {{ source('raw', 'raw_providers') }}
qualify row_number() over (
    partition by provider_id order by _loaded_at desc
) = 1
