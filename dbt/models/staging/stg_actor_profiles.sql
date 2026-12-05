-- GitHub user profiles (location, company). Latest fetch wins.
select
    lower(login)                                   as actor_login,
    actor_id,
    nullif(trim(location), '')                     as location,
    nullif(trim(company), '')                      as company,
    followers,
    source,
    fetched_at
from read_parquet('{{ lake_path() }}/reference/actor_profiles/*.parquet', union_by_name = true)
where login is not null
qualify row_number() over (partition by lower(login) order by fetched_at desc) = 1
