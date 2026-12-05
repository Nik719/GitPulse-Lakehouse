-- One row per repo per day: the building block for growth and health metrics.
select
    repo_name,
    event_date,
    count(*)                                                                  as events,
    count(*) filter (where event_type = 'WatchEvent')                         as stars,
    count(*) filter (where event_type = 'ForkEvent')                          as forks,
    count(*) filter (where event_type = 'PushEvent')                          as pushes,
    coalesce(sum(push_size) filter (where event_type = 'PushEvent'), 0)       as commits,
    count(*) filter (where event_type = 'PullRequestEvent' and action = 'opened')            as prs_opened,
    count(*) filter (where event_type = 'PullRequestEvent' and action = 'closed' and pr_merged) as prs_merged,
    count(*) filter (where event_type = 'PullRequestEvent' and action = 'closed' and not pr_merged) as prs_closed_unmerged,
    count(*) filter (where event_type = 'IssuesEvent' and action = 'opened')                 as issues_opened,
    count(*) filter (where event_type = 'IssuesEvent' and action = 'closed')                 as issues_closed,
    count(*) filter (where event_type = 'ReleaseEvent')                                       as releases,
    count(distinct actor_login) filter (where not is_bot)                    as human_actors,
    count(*) filter (where is_bot)                                            as bot_events
from {{ ref('stg_events') }}
group by 1, 2
