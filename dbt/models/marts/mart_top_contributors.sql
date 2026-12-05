-- Most active human contributors and where they spend their time.
select
    e.actor_login,
    loc.location,
    coalesce(loc.is_india, false)                                     as is_india,
    count(*)                                                          as events,
    count(distinct e.repo_name)                                       as repos_touched,
    coalesce(sum(e.push_size) filter (where e.event_type = 'PushEvent'), 0) as commits,
    count(*) filter (where e.event_type = 'PullRequestEvent' and e.action = 'opened') as prs_opened,
    count(*) filter (where e.event_type = 'PullRequestReviewEvent')   as reviews,
    count(distinct e.event_date)                                      as active_days
from {{ ref('stg_events') }} e
left join {{ ref('int_actor_locations') }} loc using (actor_login)
where not e.is_bot
group by 1, 2, 3
qualify row_number() over (order by count(*) desc) <= 1000
