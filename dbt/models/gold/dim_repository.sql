select repo_id, repo_name, event_time as name_observed_at
from {{ ref('silver_events') }}
where repo_name is not null
qualify row_number() over (partition by repo_id order by event_time desc, event_id desc) = 1
