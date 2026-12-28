select source_hour, cast(to_timestamp(source_hour, 'yyyy-MM-dd-HH') as timestamp_ntz) as hour_utc,
       event_type, count(*) as events
from {{ ref('silver_events') }}
group by source_hour, event_type
