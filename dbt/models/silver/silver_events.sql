select observations.source_hour, observations.checksum, observations.event_id,
       observations.event_type, observations.event_time, observations.repo_id,
       observations.repo_name, observations.action, observations.merged
from {{ ref('silver_observations') }} as observations
inner join {{ source('publication', 'publication_scope') }} as scope
    on observations.source_hour = scope.source_hour
    and observations.checksum = scope.published_checksum
    and scope.source = 'opendigger'
    and scope.published_checksum is not null
qualify row_number() over (
    partition by observations.event_id order by observations.source_hour
) = 1
{% if var('validation_fixture', '') == 'fail' and var('source_schema', '') == 'dev' %}
union all
select source_hour, checksum, event_id, event_type, event_time, repo_id, repo_name,
       action, merged
from {{ target.schema }}.controlled_failure_missing_table
{% endif %}
