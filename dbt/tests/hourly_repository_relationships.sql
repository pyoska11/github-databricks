select activity.repo_id
from {{ ref('fact_repo_activity_hourly') }} as activity
left anti join {{ ref('dim_repository') }} as repository using (repo_id)
