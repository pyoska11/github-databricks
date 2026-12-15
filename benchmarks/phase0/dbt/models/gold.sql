select source_hour, repo_id, event_type, count(*) as event_count
from {{ ref('silver') }}
group by source_hour, repo_id, event_type
