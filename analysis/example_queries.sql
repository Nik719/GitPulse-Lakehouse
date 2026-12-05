-- Ad-hoc queries against the gold database.
--   duckdb lake/gold/gitpulse.duckdb < analysis/example_queries.sql
-- or open it in DBeaver / the DuckDB UI (`duckdb -ui lake/gold/gitpulse.duckdb`).

-- 1. Fastest-growing repositories
select growth_rank, repo_name, language, stars_first_half, stars_second_half, growth_ratio, star_gain
from marts.mart_fastest_growing_repos
order by growth_rank
limit 15;

-- 2. Most active languages among developers in India, vs. their worldwide share
select activity_rank, language, developers, events, top_city,
       share_of_india_pct, share_of_world_pct, india_affinity_index
from marts.mart_language_activity_india
order by activity_rank
limit 15;

-- 3. Healthiest busy repos (many contributors, work spread out, PRs get merged)
select repo_name, language, contributors, top_contributor_share, pr_merge_rate, issue_close_ratio, bus_factor_band
from marts.mart_repo_health
where prs_opened >= 10
order by contributors desc, pr_merge_rate desc
limit 15;

-- 4. Language momentum week over week
select language, week_start, events,
       round(100.0 * (events - lag(events) over w) / nullif(lag(events) over w, 0), 1) as wow_change_pct
from marts.mart_language_trends
window w as (partition by language order by week_start)
order by language, week_start;

-- 5. Pipeline performance (processing time and rows per stage)
select stage, status, duration_s, rows_in, rows_out, rows_per_s, mb_out
from marts.mart_pipeline_performance
order by started_at desc
limit 20;

-- 6. Partition pruning in action: only the 2025-01-15/WatchEvent folder is read.
explain analyze
select repo_name, count(*) as stars
from read_parquet('lake/silver/events/*/*/*.parquet', hive_partitioning = true)
where event_date = DATE '2025-01-15' and event_type = 'WatchEvent'
group by 1 order by 2 desc limit 10;
