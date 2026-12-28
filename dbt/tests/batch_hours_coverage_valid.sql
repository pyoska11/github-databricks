{% if var('published_bootstrap', false) %}
select cast(null as string) as source_hour, cast(null as string) as checksum where false
{% else %}
select batch.source_hour, batch.published_checksum as checksum
from {{ source('publication', 'publication_scope') }} as batch
left join {{ source('github', 'ingestion_ledger') }} as ledger
    on ledger.source = 'opendigger'
    and ledger.source_hour = batch.source_hour
left join {{ ref('mart_data_coverage') }} as coverage
    on coverage.source_hour = batch.source_hour
where batch.is_batch_item = true
  and (
       ledger.source_hour is null
    or ledger.status != 'complete'
    or ledger.checksum != batch.published_checksum
    or coverage.source_hour is null
    or not coverage.validated
    or coverage.published_checksum is distinct from batch.published_checksum
  )
{% endif %}
