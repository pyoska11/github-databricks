select
    source_hour,
    cast(to_timestamp(source_hour, 'yyyy-MM-dd-HH') as timestamp_ntz) as hour_utc,
    repo_id,
    count(*) as events,
    count_if(event_type = 'WatchEvent' and action = 'started') as star_events,
    count_if(event_type = 'ForkEvent') as forks,
    count_if(event_type = 'PullRequestEvent' and action = 'opened') as prs_opened,
    count_if(event_type = 'PullRequestEvent' and action = 'closed') as prs_closed,
    count_if(event_type = 'PullRequestEvent' and action = 'closed' and merged) as prs_merged,
    count_if(event_type = 'IssuesEvent' and action = 'opened') as issues_opened,
    count_if(event_type = 'IssuesEvent' and action = 'closed') as issues_closed
from {{ ref('silver_events') }}
group by source_hour, repo_id
