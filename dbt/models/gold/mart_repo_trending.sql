with last_days as (
    select max(cast(hour_utc as date)) as latest_day
    from {{ ref('mart_data_coverage') }} where validated
),
matched as (
    select
        today.source_hour as current_hour,
        yesterday.source_hour as prior_hour,
        last_days.latest_day
    from last_days
    inner join {{ ref('mart_data_coverage') }} as today
        on cast(today.hour_utc as date) = last_days.latest_day and today.validated
    inner join {{ ref('mart_data_coverage') }} as yesterday
        on yesterday.hour_utc = today.hour_utc - interval 1 day and yesterday.validated
),
counts as (
    select repo_id, latest_day, sum(current_stars) as star_events,
           sum(prior_stars) as prior_star_events
    from (
        select activity.repo_id, matched.latest_day, activity.star_events as current_stars,
               0 as prior_stars
        from matched
        join {{ ref('fact_repo_activity_hourly') }} as activity
            on activity.source_hour = matched.current_hour
        union all
        select activity.repo_id, matched.latest_day, 0 as current_stars,
               activity.star_events as prior_stars
        from matched
        join {{ ref('fact_repo_activity_hourly') }} as activity
            on activity.source_hour = matched.prior_hour
    )
    group by repo_id, latest_day
)
select counts.*, repository.repo_name,
       star_events - prior_star_events as star_event_change,
       try_divide(star_events - prior_star_events, prior_star_events) as relative_change,
       (select count(*) from matched) as comparable_hours
from counts
left join {{ ref('dim_repository') }} as repository using (repo_id)
