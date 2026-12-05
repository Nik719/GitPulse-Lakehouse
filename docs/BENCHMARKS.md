# Benchmarks: partitioned vs unpartitioned Parquet

> This copy was produced on a month of **synthetic** GH Archive-format data (`generate-sample --days 31
> --events-per-hour 40000`) in a 4-core Linux sandbox. Running `python -m gitpulse benchmark --rebuild`
> after processing real data overwrites it with your own numbers.

_Generated 2026-12-03T12:00:39+00:00 by `python -m gitpulse benchmark` on Linux (x86_64), 27,868,271 silver rows across 31 days (2025-01-01 to 2025-01-31)._

Both layouts hold the same rows and columns with zstd compression. *Partitioned* is `event_date=/event_type=` directories sorted by repo; *unpartitioned* is the same data randomly shuffled into ~128 MB files. Times are the median of several warm runs.

| Engine | Query | Layout | Median time | Files read | Data considered | Speed-up |
|---|---|---|---:|---:|---:|---:|
| duckdb | Q1: Top starred repos on one day | partitioned | 0.020s | 1 | 2.1 MB | 4.51x |
| duckdb | Q1: Top starred repos on one day | unpartitioned | 0.092s | 6 | 923.6 MB | baseline |
| duckdb | Q2: Merged PRs per repo, first week | partitioned | 0.027s | 7 | 16.8 MB | 7.92x |
| duckdb | Q2: Merged PRs per repo, first week | unpartitioned | 0.215s | 6 | 923.6 MB | baseline |
| duckdb | Q3: Pushes by hour, whole period | partitioned | 0.057s | 31 | 317.0 MB | 1.37x |
| duckdb | Q3: Pushes by hour, whole period | unpartitioned | 0.078s | 6 | 923.6 MB | baseline |
| duckdb | Q4: Events per type, full scan (control) | partitioned | 0.058s | 465 | 753.8 MB | 1.09x |
| duckdb | Q4: Events per type, full scan (control) | unpartitioned | 0.062s | 6 | 923.6 MB | baseline |
| spark | Q1: Top starred repos on one day | partitioned | 0.161s | 1 | 2.1 MB | 2.46x |
| spark | Q1: Top starred repos on one day | unpartitioned | 0.396s | 6 | 923.6 MB | baseline |
| spark | Q2: Merged PRs per repo, first week | partitioned | 0.250s | 7 | 16.8 MB | 2.44x |
| spark | Q2: Merged PRs per repo, first week | unpartitioned | 0.610s | 6 | 923.6 MB | baseline |
| spark | Q3: Pushes by hour, whole period | partitioned | 0.295s | 31 | 317.0 MB | 2.12x |
| spark | Q3: Pushes by hour, whole period | unpartitioned | 0.625s | 6 | 923.6 MB | baseline |
| spark | Q4: Events per type, full scan (control) | partitioned | 0.459s | 465 | 753.8 MB | 1.54x |
| spark | Q4: Events per type, full scan (control) | unpartitioned | 0.705s | 6 | 923.6 MB | baseline |
| duckdb | Q1: Top starred repos on one day | raw json.gz (1 day) | 1.496s | 24 | 114.0 MB | 73x slower than partitioned |

## Headline

- duckdb Q1: **4.5x faster** with partitioning (0.092s -> 0.020s)
- duckdb Q2: **7.9x faster** with partitioning (0.215s -> 0.027s)
- duckdb Q3: **1.4x faster** with partitioning (0.078s -> 0.057s)
- spark Q1: **2.5x faster** with partitioning (0.396s -> 0.161s)
- spark Q2: **2.4x faster** with partitioning (0.610s -> 0.250s)
- spark Q3: **2.1x faster** with partitioning (0.625s -> 0.295s)
- Same Q1 on raw `.json.gz`: 1.50s, **73x slower** than partitioned Parquet

**Reading the table.** Q1 and Q2 filter on the partition columns, so the partitioned layout skips most directories without opening them. Q3 filters only on event type, so it still prunes every non-push directory. Q4 has no filter and is the honest control: partitioning can't help a full scan, and any gap there comes from file count, not pruning. The raw JSON row shows the cost of querying GH Archive files directly, before the bronze/silver layers exist.
