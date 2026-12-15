with observed as (
    select source_hour, checksum, count(*) as observations
    from {{ ref('silver_observations') }}
    group by source_hour, checksum
)
select ledger.source_hour
from {{ source('github', 'ingestion_ledger') }} as ledger
left join observed on ledger.source_hour = observed.source_hour and ledger.checksum = observed.checksum
where ledger.status = 'complete'
  and (coalesce(observed.observations, 0) > ledger.bronze_rows - ledger.quarantine_rows
       or (observed.source_hour is null and ledger.bronze_rows > ledger.quarantine_rows))
