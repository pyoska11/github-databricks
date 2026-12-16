select source_hour, checksum, event_id
from {{ ref('silver_observations') }}
group by source_hour, checksum, event_id
having count(*) > 1
