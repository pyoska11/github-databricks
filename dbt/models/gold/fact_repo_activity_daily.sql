select
    cast(hour_utc as date) as day_utc,
    repo_id,
    sum(events) as events,
    sum(star_events) as star_events,
    sum(forks) as forks,
    sum(prs_opened) as prs_opened,
    sum(prs_closed) as prs_closed,
    sum(prs_merge_status_unknown) as prs_merge_status_unknown,
    case when sum(prs_merge_status_unknown) = 0 then sum(prs_merged) end as prs_merged,
    sum(issues_opened) as issues_opened,
    sum(issues_closed) as issues_closed
from {{ ref('fact_repo_activity_hourly') }}
group by cast(hour_utc as date), repo_id
