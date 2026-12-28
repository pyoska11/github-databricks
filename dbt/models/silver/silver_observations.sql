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
inner join {{ source('publication', 'publication_scope') }} as batch
    on batch.source_hour = bronze.source_hour
    and batch.published_checksum = bronze.checksum
    {% if not var('published_bootstrap', false) %}
    and batch.is_batch_item = true
    {% endif %}
where ledger.status = 'complete'
  and bronze.source = 'opendigger'
  and bronze.quarantine_reason is null
qualify row_number() over (
    partition by bronze.source_hour, bronze.event_id
    order by bronze.event_time, bronze.event_type, bronze.repo_id,
             bronze.repo_name, bronze.action, bronze.merged
) = 1
