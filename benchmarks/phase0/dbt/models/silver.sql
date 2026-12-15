with ranked as (
    select
        id as event_id,
        source_hour,
        type as event_type,
        try_cast(created_at as timestamp) as event_time,
        repo_id,
        repo_name,
        action,
        merged,
        row_number() over (
            partition by id
            order by source_hour, created_at, type, repo_id, repo_name, action, merged
        ) as position
    from {{ source('benchmark', 'bronze') }}
    where id is not null
      and repo_id is not null
      and try_cast(created_at as timestamp) is not null
)
select event_id, source_hour, event_type, event_time, repo_id, repo_name, action, merged
from ranked
where position = 1
