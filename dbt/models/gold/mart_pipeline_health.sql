select
    max(published_at) as last_publication_at_utc,
    max(case when validated then hour_utc end) as latest_published_hour_utc,
    max(hour_utc) as latest_expected_hour_utc,
    timestampdiff(
        hour, max(case when validated then hour_utc end), max(hour_utc)
    ) as publication_lag_hours,
    count(*) as expected_hours,
    count_if(validated) as published_hours,
    count_if(ingestion_status = 'missing') as missing_hours,
    count_if(ingestion_status = 'pending') as pending_hours,
    count_if(ingestion_status = 'failed') as failed_hours,
    count_if(
        ingestion_status = 'complete' and ingestion_checksum is not null
        and not (ingestion_checksum <=> published_checksum)
    ) as awaiting_publication_hours,
    count_if(not validated) as backlog_hours,
    round(try_divide(count_if(validated), count(*)), 4) as availability,
    sum(case when validated then source_rows else 0 end) as published_source_events,
    max_by(duration_seconds, struct(published_at, hour_utc)) as latest_ingestion_seconds,
    max_by(run_id, struct(published_at, hour_utc)) as latest_ingestion_run_id
from {{ ref('mart_data_coverage') }}
