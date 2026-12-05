-- Pipeline observability: time, throughput and volume per stage per run.
select
    run_id,
    stage,
    status,
    started_at,
    duration_s,
    rows_in,
    rows_out,
    rows_per_s,
    files_out,
    round(bytes_out / 1024 / 1024, 1) as mb_out
from {{ ref('stg_pipeline_runs') }}
order by started_at
