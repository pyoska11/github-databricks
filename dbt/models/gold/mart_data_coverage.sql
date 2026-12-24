with bounds as (
    select
        to_timestamp('{{ var("coverage_start", "2026-12-15-07") }}', 'yyyy-MM-dd-HH') as first_hour,
        date_trunc(
            'hour', current_timestamp() - interval {{ var('archive_publication_lag_minutes', 60) }} minutes
        ) - interval 1 hour as last_hour
),
expected as (
    select explode(sequence(first_hour, last_hour, interval 1 hour)) as hour_utc
    from bounds where first_hour <= last_hour
    union
    select to_timestamp(ledger.source_hour, 'yyyy-MM-dd-HH') as hour_utc
    from {{ source('github', 'ingestion_ledger') }} as ledger
    cross join bounds
    where ledger.source = 'opendigger'
      and to_timestamp(ledger.source_hour, 'yyyy-MM-dd-HH') <= bounds.last_hour
)
select
    cast(expected.hour_utc as timestamp_ntz) as hour_utc,
    date_format(expected.hour_utc, 'yyyy-MM-dd-HH') as source_hour,
    coalesce(ledger.status, 'missing') as ingestion_status,
    coalesce(scope.published_checksum is not null, false) as validated,
    scope.published_checksum is not null as published,
    ledger.checksum as ingestion_checksum,
    scope.published_checksum,
    ledger.attempts,
    ledger.source_rows,
    ledger.bronze_rows,
    ledger.quarantine_rows,
    ledger.completed_at,
    ledger.published_at,
    ledger.error_category,
    ledger.run_id,
    ledger.duration_seconds
from expected
left join {{ source('github', 'ingestion_ledger') }} as ledger
    on ledger.source = 'opendigger'
    and ledger.source_hour = date_format(expected.hour_utc, 'yyyy-MM-dd-HH')
left join {{ source('publication', 'publication_scope') }} as scope
    on scope.source = 'opendigger'
    and scope.source_hour = date_format(expected.hour_utc, 'yyyy-MM-dd-HH')
