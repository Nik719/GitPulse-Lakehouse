-- Repository health scorecard for repos with meaningful activity.
with totals as (
    select
        repo_name,
        sum(events)                 as events,
        sum(stars)                  as stars,
        sum(forks)                  as forks,
        sum(commits)                as commits,
        sum(prs_opened)             as prs_opened,
        sum(prs_merged)             as prs_merged,
        sum(prs_closed_unmerged)    as prs_closed_unmerged,
        sum(issues_opened)          as issues_opened,
        sum(issues_closed)          as issues_closed,
        sum(releases)               as releases,
        sum(bot_events)             as bot_events,
        count(*)                    as active_days
    from {{ ref('int_repo_daily_activity') }}
    group by 1
),
contributors as (
    select repo_name,
           count(distinct actor_login)                                   as contributors,
           max(n) * 1.0 / sum(n)                                         as top_contributor_share
    from (
        select repo_name, actor_login, count(*) as n
        from {{ ref('stg_events') }}
        where not is_bot and event_type in ('PushEvent', 'PullRequestEvent', 'PullRequestReviewEvent')
        group by 1, 2
    )
    group by 1
)
select
    t.*,
    l.language,
    coalesce(c.contributors, 0)                                                    as contributors,
    round(c.top_contributor_share, 3)                                              as top_contributor_share,
    round(t.prs_merged / nullif(t.prs_merged + t.prs_closed_unmerged, 0), 3)       as pr_merge_rate,
    round(t.issues_closed / nullif(t.issues_opened, 0), 3)                         as issue_close_ratio,
    round(t.bot_events / nullif(t.events, 0), 3)                                   as bot_share,
    case
        when coalesce(c.contributors, 0) >= 5 and c.top_contributor_share < 0.5 then 'healthy'
        when coalesce(c.contributors, 0) >= 2 then 'concentrated'
        else 'single-maintainer'
    end                                                                            as bus_factor_band
from totals t
left join contributors c using (repo_name)
left join {{ ref('int_repo_languages') }} l using (repo_name)
where t.events >= 25
