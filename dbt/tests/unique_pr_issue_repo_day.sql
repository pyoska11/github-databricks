select day_utc, repo_id
from {{ ref('mart_pr_issue_activity') }}
group by day_utc, repo_id
having count(*) > 1
