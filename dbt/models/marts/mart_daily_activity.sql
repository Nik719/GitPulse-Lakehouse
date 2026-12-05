-- Platform-wide daily volume by event type.
select
    event_date,
    event_type,
    count(*)                                        as events,
    count(distinct actor_login)                     as actors,
    count(distinct repo_name)                       as repos,
    count(*) filter (where is_bot)                  as bot_events
from {{ ref('stg_events') }}
group by 1, 2
