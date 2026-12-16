with health as (
    select
        count(*) as row_count,
        max(published_hours) as published_hours,
        max(missing_hours) as missing_hours,
        max(pending_hours) as pending_hours,
        max(failed_hours) as failed_hours,
        max(awaiting_publication_hours) as awaiting_publication_hours,
        max(published_source_events) as published_source_events
    from {{ ref('mart_pipeline_health') }}
)
select *
from health
where row_count != 1
   or coalesce(published_hours, -1) < 0
   or coalesce(missing_hours, -1) < 0
   or coalesce(pending_hours, -1) < 0
   or coalesce(failed_hours, -1) < 0
   or coalesce(awaiting_publication_hours, -1) < 0
   or coalesce(published_source_events, -1) < 0
