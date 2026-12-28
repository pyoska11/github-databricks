select source_hour, repo_id
from {{ ref('fact_repo_activity_hourly') }}
where least(events, star_events, forks, prs_opened, prs_closed, prs_merged, issues_opened, issues_closed) < 0
   or prs_merged > prs_closed
   or prs_merge_status_unknown < 0
   or prs_merge_status_unknown > prs_closed
   or greatest(star_events, forks, prs_opened, prs_closed, issues_opened, issues_closed) > events
