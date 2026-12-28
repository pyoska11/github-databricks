{% if var('published_bootstrap', false) %}
select cast(null as string) as source_hour, cast(null as string) as checksum where false
{% else %}
with batch as (
    select source_hour, published_checksum as checksum
    from {{ source('publication', 'publication_scope') }}
    where is_batch_item = true
),
scope as (
    select source_hour, published_checksum
    from {{ source('publication', 'publication_scope') }}
    where source = 'opendigger' and published_checksum is not null
),
missing_or_changed as (
    select batch.source_hour, batch.checksum
    from batch
    left join scope
        on scope.source_hour = batch.source_hour
    where scope.source_hour is null
       or scope.published_checksum != batch.checksum
),
duplicate_scope as (
    select source_hour, cast(null as string) as checksum
    from scope
    group by source_hour
    having count(*) > 1
),
invalid_checksum as (
    select source_hour, published_checksum as checksum
    from scope
    where not (published_checksum rlike '^[0-9a-f]{64}$')
)
select * from missing_or_changed
union all
select * from duplicate_scope
union all
select * from invalid_checksum
{% endif %}
