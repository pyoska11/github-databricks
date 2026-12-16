select source_hour, repo_id
from {{ ref('fact_repo_activity_hourly') }}
group by source_hour, repo_id
having count(*) > 1
