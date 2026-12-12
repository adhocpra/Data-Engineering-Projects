-- Silver: typed, trimmed member records (one row per member).

select
    member_id,
    initcap(trim(first_name))              as first_name,
    initcap(trim(last_name))               as last_name,
    try_to_date(date_of_birth)             as date_of_birth,
    upper(trim(gender))                    as gender,
    upper(trim(state))                     as state,
    upper(trim(plan_type))                 as plan_type,
    try_to_date(enrollment_date)           as enrollment_date,
    _loaded_at
from {{ source('raw', 'raw_members') }}
qualify row_number() over (
    partition by member_id order by _loaded_at desc
) = 1
