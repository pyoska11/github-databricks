select
    daily.day_utc, daily.repo_id, repository.repo_name,
    daily.prs_opened, daily.prs_closed, daily.prs_merged, daily.prs_merge_status_unknown,
    daily.issues_opened, daily.issues_closed
from {{ ref('fact_repo_activity_daily') }} as daily
left join {{ ref('dim_repository') }} as repository using (repo_id)
