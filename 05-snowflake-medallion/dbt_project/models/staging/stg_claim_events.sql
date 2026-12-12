-- Silver: flatten semi-structured claim events out of VARIANT.
-- Demonstrates Snowflake's native JSON handling: colon path access
-- with explicit casts, no separate JSON parser or ETL step.

select
    event_data:event_id::string        as event_id,
    event_data:claim_id::string        as claim_id,
    event_data:event_type::string      as event_type,
    event_data:event_ts::timestamp_ntz as event_ts,
    event_data:source_system::string   as source_system,
    event_data:payload:channel::string  as channel,
    event_data:payload:priority::string as priority,
    event_data:payload:notes::string    as notes,
    _loaded_at
from {{ source('raw', 'raw_claim_events') }}
