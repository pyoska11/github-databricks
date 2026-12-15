with expected as (
    select cast(hour_utc as date) as day_utc, repo_id, sum(events) as events
    from {{ ref('fact_repo_activity_hourly') }}
    group by cast(hour_utc as date), repo_id
)
select day_utc, repo_id
from expected full outer join {{ ref('fact_repo_activity_daily') }} as actual using (day_utc, repo_id)
where expected.events is distinct from actual.events
