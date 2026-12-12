{% snapshot snap_providers %}

{{
    config(
        target_schema='snapshots',
        unique_key='provider_id',
        strategy='timestamp',
        updated_at='updated_at',
        invalidate_hard_deletes=True
    )
}}

-- Slowly-changing provider dimension (Type 2).
-- When a provider's specialty/state/is_active changes and updated_at moves,
-- dbt closes the old row (dbt_valid_to) and opens a new one. dim_provider
-- reads from here, so history is preserved instead of overwritten.
select
    provider_id,
    provider_name,
    specialty,
    state,
    is_active,
    updated_at
from {{ ref('stg_providers') }}

{% endsnapshot %}
