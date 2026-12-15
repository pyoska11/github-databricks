with expected as (
    select source_hour, event_type, count(*) as event_count
    from {{ ref('silver') }}
    group by source_hour, event_type
),
actual as (
    select source_hour, event_type, sum(event_count) as event_count
    from {{ ref('gold') }}
    group by source_hour, event_type
)
select source_hour, event_type
from expected
full outer join actual using (source_hour, event_type)
where expected.event_count is distinct from actual.event_count
