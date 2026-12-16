{{ config(
    materialized='incremental',
    full_refresh=false,
    incremental_strategy='merge',
    unique_key=['source_hour', 'checksum', 'event_id'],
    on_schema_change='sync_all_columns'
) }}

select
    bronze.source_hour,
    bronze.checksum,
    bronze.event_id,
    bronze.event_type,
    bronze.event_time,
    bronze.repo_id,
    bronze.repo_name,
    bronze.action,
    bronze.merged
from {{ source('github', 'bronze') }} as bronze
inner join {{ source('github', 'ingestion_ledger') }} as ledger
    on bronze.source = ledger.source
    and bronze.source_hour = ledger.source_hour
    and bronze.checksum = ledger.checksum
where ledger.status = 'complete'
  and bronze.quarantine_reason is null
{% if is_incremental() %}
  and bronze.source_hour in (
      select source_hour
      from {{ source('github', 'ingestion_ledger') }}
      where source = 'opendigger'
        and status = 'complete'
        and not (checksum <=> published_checksum)
  )
{% endif %}
qualify row_number() over (
    partition by bronze.source_hour, bronze.event_id
    order by bronze.event_time, bronze.event_type, bronze.repo_id,
             bronze.repo_name, bronze.action, bronze.merged
) = 1
