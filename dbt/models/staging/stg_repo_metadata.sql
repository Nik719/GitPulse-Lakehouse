-- Repository metadata from the GitHub API (primary language, stars). Latest fetch wins.
select
    lower(repo_name)                               as repo_name,
    repo_id,
    language,
    stargazers_count,
    source,
    fetched_at
from read_parquet('{{ lake_path() }}/reference/repo_metadata/*.parquet', union_by_name = true)
where repo_name is not null
qualify row_number() over (partition by lower(repo_name) order by fetched_at desc) = 1
