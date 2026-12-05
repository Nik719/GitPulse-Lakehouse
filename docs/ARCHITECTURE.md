# Architecture

```mermaid
flowchart LR
    A[GH Archive<br/>hourly .json.gz] -->|download.py<br/>parallel, resumable| B[(data/raw)]
    B -->|bronze.py<br/>PySpark| C[(Bronze<br/>Parquet by event_date)]
    B -.->|corrupt lines| Q[(Quarantine)]
    C -->|silver.py<br/>PySpark| D[(Silver<br/>Parquet by event_date / event_type)]
    G[GitHub REST API] -->|enrich.py| R[(Reference<br/>locations, languages)]
    D --> E[dbt + DuckDB]
    R --> E
    S[seeds/india_locations.csv] --> E
    E --> F[(Gold marts<br/>gitpulse.duckdb)]
    D -->|benchmark.py| H[docs/BENCHMARKS.md]
    C & D & E -.->|metrics.py| M[(_metrics/pipeline_runs.jsonl)]
```

## Layers

| Layer | Location | Format | Partitioning | What changes |
|---|---|---|---|---|
| Raw | `data/raw/YYYY-MM-DD-H.json.gz` | gzipped JSON lines | one file per hour | Nothing: exactly what GH Archive serves |
| Bronze | `lake/bronze/events/` | Parquet (zstd) | `event_date` | Envelope parsed with an explicit schema, `payload` kept as raw JSON, lineage columns added, corrupt lines quarantined |
| Silver | `lake/silver/events/` | Parquet (zstd) | `event_date`, `event_type` | Payload flattened into ~30 typed columns, duplicates removed, bots flagged, names normalised, sorted by repo |
| Reference | `lake/reference/` | Parquet | none | GitHub user locations and repo languages (API or synthetic) |
| Gold | `lake/gold/gitpulse.duckdb` | DuckDB tables | n/a | dbt staging views, intermediate tables, analytics marts, tests |

## Design decisions

**Explicit schemas, not inference.** Inferring a schema over a month of JSON means reading it twice and
getting different types on different days. `schemas.py` declares the envelope and only the payload fields
we use; when GitHub drops a field (as it did with the 2025 Events API payload slimming), the column becomes
null instead of failing the job.

**Payload stays raw in bronze.** Each event type has a different payload shape. Keeping it as a JSON string
in bronze means bronze never has to be rebuilt when silver needs a new field: re-run silver only.

**Two-level partitioning in silver.** Almost every question filters on a date range and an event type
("stars last week", "PRs merged in January"). `event_date=/event_type=` directories let Spark and DuckDB
skip everything else without opening a file. Within each partition rows are sorted by `repo_id`, which
keeps Parquet min/max statistics tight for repo lookups.

**Idempotent, re-runnable jobs.** Spark writes with `partitionOverwriteMode=dynamic`, so re-processing
2025-01-15 replaces only that day. The downloader writes to `.part` files and skips completed files.

**Deduplication on (event_date, event_id).** GH Archive sometimes delivers an event twice. Each id belongs
to one day, so including the date in the key keeps the shuffle inside a partition.

**Spark for the heavy lifting, DuckDB for serving.** Parsing and reshaping 100M+ JSON events is a
distributed-style job and runs in PySpark. Aggregating the clean Parquet is fast enough in-process, so dbt
runs on DuckDB reading the silver files directly: no warehouse to stand up.

**Locations need enrichment.** GH Archive has no geography. `enrich.py` fetches profiles for the most
active developers from the GitHub API (cached, rate-limit aware); `int_actor_locations` maps the free-text
location to India / city / state with word-boundary regexes from a seed file, so "Indiana" is not India.

**Observability built in.** Every stage records start time, duration, rows in/out, files and bytes written
to `lake/_metrics/pipeline_runs.jsonl`. dbt exposes it as `mart_pipeline_performance`, and
`python -m gitpulse report` prints it.

## dbt lineage

```
stg_events ─┬─ int_repo_daily_activity ─┬─ mart_fastest_growing_repos
            │                           └─ mart_repo_health
            ├─ int_repo_languages ──────┬─ mart_language_activity_india
stg_repo_metadata ┘                     ├─ mart_language_trends
stg_actor_profiles ─ int_actor_locations┤  (+ mart_top_contributors)
india_locations (seed) ┘                │
stg_events ─ mart_daily_activity, mart_activity_heatmap
stg_pipeline_runs ─ mart_pipeline_performance
```

Run `cd dbt && dbt docs generate --profiles-dir . && dbt docs serve --profiles-dir .` for the interactive graph.
