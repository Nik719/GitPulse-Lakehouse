-- Weekly activity per language across everyone (not just India).
select
    date_trunc('week', e.event_date)::date          as week_start,
    l.language,
    count(*)                                        as events,
    count(distinct e.actor_login)                   as developers,
    count(distinct e.repo_name)                     as repos,
    count(*) filter (where e.event_type = 'WatchEvent') as stars
from {{ ref('stg_events') }} e
join {{ ref('int_repo_languages') }} l using (repo_name)
where not e.is_bot
group by 1, 2
