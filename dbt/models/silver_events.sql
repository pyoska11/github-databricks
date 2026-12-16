select observations.source_hour, observations.checksum, observations.event_id,
       observations.event_type, observations.event_time, observations.repo_id,
       observations.repo_name, observations.action, observations.merged
from {{ ref('silver_observations') }} as observations
inner join {{ source('github', 'ingestion_ledger') }} as ledger
    on observations.source_hour = ledger.source_hour
    and observations.checksum = ledger.published_checksum
    and ledger.source = 'opendigger'
    and ledger.published_checksum is not null
qualify row_number() over (
    partition by observations.event_id order by observations.source_hour
) = 1
