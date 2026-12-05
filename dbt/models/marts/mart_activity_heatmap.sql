-- When does GitHub work happen? Events by weekday x UTC hour.
select
    dayname(created_at)                  as weekday,
    isodow(created_at)                   as weekday_num,
    event_hour                           as hour_utc,
    count(*)                             as events,
    count(*) filter (where not is_bot)   as human_events
from {{ ref('stg_events') }}
group by 1, 2, 3
