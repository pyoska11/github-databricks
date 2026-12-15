select source_hour, checksum, event_id, event_type, event_time, repo_id, repo_name, action, merged
from {{ ref('silver_observations') }}
qualify row_number() over (partition by event_id order by source_hour) = 1
