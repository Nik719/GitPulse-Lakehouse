-- "What are the most active programming languages among developers in India?"
-- Joins human (non-bot) events to the actor's profile location and the repo's language,
-- then compares each language's share in India with its share worldwide.
with located as (
    select
        e.event_type,
        e.actor_login,
        e.repo_name,
        l.language,
        coalesce(loc.is_india, false) as is_india,
        loc.india_city
    from {{ ref('stg_events') }} e
    join {{ ref('int_repo_languages') }} l using (repo_name)
    left join {{ ref('int_actor_locations') }} loc using (actor_login)
    where not e.is_bot
      and loc.actor_login is not null   -- only actors whose location we know
),
india as (
    select
        language,
        count(*)                                                        as events,
        count(distinct actor_login)                                     as developers,
        count(distinct repo_name)                                       as repos,
        count(*) filter (where event_type = 'PushEvent')                as pushes,
        count(*) filter (where event_type = 'PullRequestEvent')         as pull_request_events,
        count(*) filter (where event_type = 'WatchEvent')               as stars_given,
        mode(india_city)                                                as top_city
    from located
    where is_india
    group by 1
),
world as (
    select language, count(*) as events_world
    from located
    group by 1
)
select
    i.language,
    i.events,
    i.developers,
    i.repos,
    i.pushes,
    i.pull_request_events,
    i.stars_given,
    i.top_city,
    round(100.0 * i.events / sum(i.events) over (), 2)              as share_of_india_pct,
    round(100.0 * w.events_world / sum(w.events_world) over (), 2)  as share_of_world_pct,
    round((1.0 * i.events / sum(i.events) over ())
          / nullif(1.0 * w.events_world / sum(w.events_world) over (), 0), 2) as india_affinity_index,
    row_number() over (order by i.events desc, i.language)          as activity_rank
from india i
join world w using (language)
where i.events >= {{ var('min_events_per_language') }}
