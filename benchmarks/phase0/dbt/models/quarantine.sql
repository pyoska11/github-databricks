{{ config(materialized='view') }}

select
    *,
    case
        when id is null then 'missing_event_id'
        when repo_id is null then 'missing_repo_id'
        when try_cast(created_at as timestamp) is null then 'invalid_event_time'
    end as reason
from {{ source('benchmark', 'bronze') }}
where id is null
   or repo_id is null
   or try_cast(created_at as timestamp) is null
