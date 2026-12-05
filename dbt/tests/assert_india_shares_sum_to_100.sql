-- India language shares are percentages of the languages that pass the threshold,
-- so they can't exceed 100 in total.
select sum(share_of_india_pct) as total
from {{ ref('mart_language_activity_india') }}
having sum(share_of_india_pct) > 100.5
