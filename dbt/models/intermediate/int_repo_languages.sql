-- Best known language per repo: the GitHub API value when we fetched it, otherwise the
-- language most often reported in that repo's PullRequestEvent payloads.
with from_payloads as (
    select repo_name, pr_base_language as language, count(*) as n
    from {{ ref('stg_events') }}
    where pr_base_language is not null
    group by 1, 2
    qualify row_number() over (partition by repo_name order by n desc, language) = 1
)
select
    coalesce(api.repo_name, p.repo_name)                         as repo_name,
    coalesce(api.language, p.language)                           as language,
    case when api.language is not null then 'github_api' else 'pr_payload' end as language_source
from {{ ref('stg_repo_metadata') }} api
full outer join from_payloads p on api.repo_name = p.repo_name
where coalesce(api.language, p.language) is not null
