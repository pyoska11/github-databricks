with observed as (
    select source_hour, checksum, count(*) as observations
    from {{ ref('silver_observations') }}
    group by source_hour, checksum
)
select scope.source_hour
from {{ source('publication', 'publication_scope') }} as scope
inner join {{ source('github', 'ingestion_ledger') }} as ledger
    on ledger.source = scope.source
    and ledger.source_hour = scope.source_hour
    and ledger.checksum = scope.published_checksum
left join observed
    on observed.source_hour = scope.source_hour
    and observed.checksum = scope.published_checksum
where scope.source = 'opendigger'
  and scope.published_checksum is not null
  and ledger.status = 'complete'
  and ledger.archive_path is not null
  and (coalesce(observed.observations, 0) > ledger.bronze_rows - ledger.quarantine_rows
       or (observed.source_hour is null and ledger.bronze_rows > ledger.quarantine_rows))
