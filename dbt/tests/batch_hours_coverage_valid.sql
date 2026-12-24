select batch.source_hour, batch.checksum
from {{ source('publication', 'batch_items') }} as batch
left join {{ source('github', 'ingestion_ledger') }} as ledger
    on ledger.source = 'opendigger'
    and ledger.source_hour = batch.source_hour
left join {{ ref('mart_data_coverage') }} as coverage
    on coverage.source_hour = batch.source_hour
where ledger.source_hour is null
   or ledger.status != 'complete'
   or ledger.checksum != batch.checksum
   or coverage.source_hour is null
   or not coverage.validated
   or coverage.published_checksum is distinct from batch.checksum
