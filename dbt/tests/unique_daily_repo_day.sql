select day_utc, repo_id
from {{ ref('fact_repo_activity_daily') }}
group by day_utc, repo_id
having count(*) > 1
