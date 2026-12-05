-- Silver events, read straight from the partitioned Parquet lake.
-- hive_partitioning exposes event_date / event_type as columns, and filters on them
-- prune whole directories before any file is opened.
select
    event_id,
    event_type,
    created_at,
    cast(event_date as date)            as event_date,
    event_hour,
    actor_id,
    actor_login,
    is_bot,
    repo_id,
    repo_name,
    repo_owner,
    repo_short_name,
    org_login,
    action,
    ref,
    ref_type,
    push_size,
    push_distinct_size,
    pr_number,
    pr_merged,
    pr_additions,
    pr_deletions,
    pr_changed_files,
    pr_base_language,
    issue_number,
    review_state,
    fork_full_name,
    release_tag
from read_parquet('{{ lake_path() }}/silver/events/*/*/*.parquet', hive_partitioning = true)
