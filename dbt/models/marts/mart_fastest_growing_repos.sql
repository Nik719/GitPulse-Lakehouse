-- "Which repositories are growing fastest?"
-- Splits the loaded period in two equal halves and compares new stars in each half.
-- growth_ratio is (second half / first half); we also keep the absolute gain so a repo
-- going from 1 to 5 stars doesn't outrank one going from 500 to 1,500.
with bounds as (
    select min(event_date) as d0, max(event_date) as d1,
           min(event_date) + cast(floor(date_diff('day', min(event_date), max(event_date)) / 2) as integer) as mid
    from {{ ref('int_repo_daily_activity') }}
),
per_repo as (
    select
        a.repo_name,
        sum(a.stars)                                         as stars_total,
        sum(a.stars) filter (where a.event_date <= b.mid)    as stars_first_half,
        sum(a.stars) filter (where a.event_date >  b.mid)    as stars_second_half,
        sum(a.forks)                                         as forks_total,
        sum(a.prs_opened)                                    as prs_opened,
        sum(a.commits)                                       as commits,
        max(a.human_actors)                                  as peak_daily_contributors,
        min(a.event_date) filter (where a.stars > 0)         as first_star_date
    from {{ ref('int_repo_daily_activity') }} a
    cross join bounds b
    group by 1
)
select
    p.repo_name,
    l.language,
    p.stars_total,
    coalesce(p.stars_first_half, 0)                                          as stars_first_half,
    coalesce(p.stars_second_half, 0)                                         as stars_second_half,
    coalesce(p.stars_second_half, 0) - coalesce(p.stars_first_half, 0)       as star_gain,
    round(coalesce(p.stars_second_half, 0) / greatest(coalesce(p.stars_first_half, 0), 1), 2) as growth_ratio,
    p.forks_total,
    p.prs_opened,
    p.commits,
    p.peak_daily_contributors,
    p.first_star_date,
    -- Blend relative and absolute growth: log-scaled gain times ratio.
    round(ln(1 + greatest(coalesce(p.stars_second_half, 0) - coalesce(p.stars_first_half, 0), 0))
          * ln(1 + coalesce(p.stars_second_half, 0) / greatest(coalesce(p.stars_first_half, 0), 1)), 3) as growth_score,
    row_number() over (order by
          ln(1 + greatest(coalesce(p.stars_second_half, 0) - coalesce(p.stars_first_half, 0), 0))
        * ln(1 + coalesce(p.stars_second_half, 0) / greatest(coalesce(p.stars_first_half, 0), 1)) desc,
        p.stars_total desc, p.repo_name)                                    as growth_rank
from per_repo p
left join {{ ref('int_repo_languages') }} l using (repo_name)
where p.stars_total >= {{ var('min_stars_for_growth') }}
