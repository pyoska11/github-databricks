{% if var('published_bootstrap', false) %}
select cast(null as string) as source_hour, cast(null as string) as checksum where false
{% else %}
with represented_hours as (
    select source_hour, published_checksum as checksum
    from {{ source('publication', 'publication_scope') }}
    where is_batch_item = true
),
expected as (
    select bronze.source_hour, bronze.checksum, bronze.event_id, bronze.event_type,
           bronze.event_time, bronze.repo_id, bronze.repo_name, bronze.action, bronze.merged
    from {{ source('github', 'bronze') }} as bronze
    join represented_hours using (source_hour, checksum)
    where bronze.source = 'opendigger' and bronze.quarantine_reason is null
    qualify row_number() over (
        partition by bronze.source_hour, bronze.event_id
        order by bronze.event_time, bronze.event_type, bronze.repo_id, bronze.repo_name,
                 bronze.action, bronze.merged
    ) = 1
),
actual as (
    select silver.source_hour, silver.checksum, silver.event_id, silver.event_type,
           silver.event_time, silver.repo_id, silver.repo_name, silver.action, silver.merged
    from {{ ref('silver_observations') }} as silver
    join represented_hours using (source_hour, checksum)
),
missing as (select * from expected except all select * from actual),
unexpected as (select * from actual except all select * from expected)
select * from missing
union all
select * from unexpected
{% endif %}
