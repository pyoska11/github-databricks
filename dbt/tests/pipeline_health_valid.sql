with health as (
    select
        count(*) as row_count,
        max(expected_hours) as expected_hours,
        max(published_hours) as published_hours,
        max(missing_hours) as missing_hours,
        max(pending_hours) as pending_hours,
        max(failed_hours) as failed_hours,
        max(awaiting_publication_hours) as awaiting_publication_hours,
        max(backlog_hours) as backlog_hours,
        max(availability) as availability,
        max(published_source_events) as published_source_events
    from {{ ref('mart_pipeline_health') }}
)
select *
from health
where row_count != 1
   or coalesce(expected_hours, -1) < 0
   or coalesce(published_hours, -1) < 0
   or coalesce(missing_hours, -1) < 0
   or coalesce(pending_hours, -1) < 0
   or coalesce(failed_hours, -1) < 0
   or coalesce(awaiting_publication_hours, -1) < 0
   or coalesce(backlog_hours, -1) < 0
   or coalesce(availability, -1) < 0
   or coalesce(availability, 2) > 1
   or coalesce(published_source_events, -1) < 0
