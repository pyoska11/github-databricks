with bronze as (
    select count(*) as rows, count(distinct id) as distinct_ids
    from {{ source('benchmark', 'bronze') }}
),
quarantine as (
    select count(*) as rows
    from {{ ref('quarantine') }}
),
eligible as (
    select count(distinct id) as distinct_ids
    from {{ source('benchmark', 'bronze') }}
    where id is not null
      and repo_id is not null
      and try_cast(created_at as timestamp) is not null
),
silver as (
    select count(*) as rows
    from {{ ref('silver') }}
)
select bronze.rows, quarantine.rows, silver.rows
from bronze, quarantine, eligible, silver
where silver.rows <> eligible.distinct_ids
   or silver.rows + quarantine.rows > bronze.rows
   or silver.rows > bronze.distinct_ids
