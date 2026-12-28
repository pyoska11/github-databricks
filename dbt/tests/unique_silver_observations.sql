{% if var('validation_fixture', '') == 'fail' and var('source_schema', '') == 'dev' %}
select source_hour, checksum, event_id
from {{ ref('silver_observations') }}
limit 1
{% else %}
select source_hour, checksum, event_id
from {{ ref('silver_observations') }}
group by source_hour, checksum, event_id
having count(*) > 1
{% endif %}
