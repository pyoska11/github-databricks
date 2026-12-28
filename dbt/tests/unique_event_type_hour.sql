select source_hour, event_type
from {{ ref('mart_event_type_hourly') }}
group by source_hour, event_type
having count(*) > 1
