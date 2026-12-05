-- Map free-text GitHub profile locations to India / city / state using the seed of
-- regex patterns (word boundaries, so "Indiana" doesn't count as India).
with matches as (
    select
        a.actor_login,
        a.location,
        l.place,
        l.state,
        row_number() over (
            partition by a.actor_login
            order by (l.place is null), length(l.pattern) desc
        ) as rk
    from {{ ref('stg_actor_profiles') }} a
    join {{ ref('india_locations') }} l
      on regexp_matches(lower(a.location), l.pattern)
)
select
    p.actor_login,
    p.location,
    m.actor_login is not null           as is_india,
    nullif(m.place, '')                 as india_city,
    nullif(m.state, '')                 as india_state
from {{ ref('stg_actor_profiles') }} p
left join matches m on m.actor_login = p.actor_login and m.rk = 1
