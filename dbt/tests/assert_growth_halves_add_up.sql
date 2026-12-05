-- Stars in the two halves must add up to the total for every ranked repo.
select repo_name
from {{ ref('mart_fastest_growing_repos') }}
where stars_first_half + stars_second_half <> stars_total
