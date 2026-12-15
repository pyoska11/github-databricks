with expected as (
    select source_hour, count(*) as events
    from {{ ref('silver_events') }}
    group by source_hour
),
actual as (
    select source_hour, sum(events) as events
    from {{ ref('fact_repo_activity_hourly') }}
    group by source_hour
)
select source_hour
from expected full outer join actual using (source_hour)
where expected.events is distinct from actual.events
