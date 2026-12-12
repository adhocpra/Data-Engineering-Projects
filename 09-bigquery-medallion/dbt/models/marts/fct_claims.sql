{{ config(
    materialized='incremental',
    unique_key='claim_id',
    incremental_strategy='merge',
    partition_by={
        'field': 'service_date',
        'data_type': 'date',
        'granularity': 'month'
    },
    cluster_by=['provider_id', 'payer'],
    require_partition_filter=true
) }}

-- Fact: claims (star-schema centre).
-- Incremental MERGE on claim_id: re-running dbt only merges new/changed
-- claims instead of rebuilding the table. On incremental runs the
-- is_incremental() filter restricts the scan to a recent service_date
-- window, which is also what makes BigQuery prune partitions instead of
-- scanning the whole table (the main on-demand cost lever).
-- require_partition_filter=true makes any downstream query without a
-- service_date filter fail fast instead of silently scanning everything.
select
    claim_id,
    encounter_id,
    farm_fingerprint(provider_id) as provider_key,
    provider_id,
    farm_fingerprint(payer)       as payer_key,
    payer,
    service_date                  as date_key,
    service_date,
    submitted_date,
    claim_status,
    encounter_type,
    diagnosis_code,
    procedure_code,
    billed_amount,
    paid_amount,
    write_off_amount,
    paid_ratio,
    days_to_submit,
    is_denied
from {{ ref('int_claim_encounter') }}

{% if is_incremental() %}
    -- Only reprocess the last 45 days of service dates on each run.
    -- Late-arriving claims older than the window need a --full-refresh
    -- (documented in RUNBOOK.md) — a deliberate, visible trade-off.
    where service_date >= date_sub(
        (select coalesce(max(service_date), date '2024-01-01') from {{ this }}),
        interval 45 day
    )
{% endif %}
