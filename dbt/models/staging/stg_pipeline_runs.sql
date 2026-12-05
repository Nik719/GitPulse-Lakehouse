-- Stage-level run metrics written by the PySpark jobs (time, rows, bytes).
select
    run_id,
    stage,
    status,
    cast(started_at as timestamptz)  as started_at,
    duration_s,
    rows_in,
    rows_out,
    rows_per_s,
    files_out,
    bytes_out
from read_json_auto('{{ lake_path() }}/_metrics/pipeline_runs.jsonl', format = 'newline_delimited')
