# GitPulse Lakehouse

**A local data lakehouse for GitHub's public event firehose.** GitPulse downloads a month of
[GH Archive](https://www.gharchive.org/) data (every public push, star, fork, pull request and issue
on GitHub, published hourly), processes it with **PySpark** into a partitioned **Parquet** lakehouse,
models it with **dbt** on **DuckDB**, and measures how much the layout speeds up real queries.

> A month of GH Archive is **~744 hourly files, tens of GB of gzipped JSON and 100M+ events**:
> far beyond what fits in a Pandas DataFrame on a laptop.

![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB) ![PySpark](https://img.shields.io/badge/PySpark-3.5-E25A1C) ![dbt](https://img.shields.io/badge/dbt-1.9%2B-FF694B) ![DuckDB](https://img.shields.io/badge/DuckDB-serving-FFF000) ![Docker](https://img.shields.io/badge/Docker-ready-2496ED)

---

## What it answers

| Question | dbt model |
|---|---|
| Which repositories are growing fastest this month? | `mart_fastest_growing_repos` |
| What are the most active programming languages among developers in India, and how does that differ from the rest of the world? | `mart_language_activity_india` |
| Which busy repos are healthy (many contributors, PRs merged, issues closed) and which depend on one person? | `mart_repo_health` |
| How is each language trending week over week? | `mart_language_trends` |
| Who are the most active human contributors? | `mart_top_contributors` |
| When does GitHub work happen (weekday x hour)? | `mart_activity_heatmap` |
| How long did each pipeline stage take, and how many rows did it process? | `mart_pipeline_performance` |

## Architecture

```mermaid
flowchart LR
    A[GH Archive<br/>hourly .json.gz] -->|download.py| B[(raw)]
    B -->|PySpark| C[(Bronze<br/>Parquet / date)]
    C -->|PySpark| D[(Silver<br/>Parquet / date / event type)]
    G[GitHub API] -->|enrich.py| R[(Reference)]
    D & R --> E[dbt + DuckDB] --> F[(Gold marts)]
    D -->|benchmark.py| H[BENCHMARKS.md]
```

* **Raw**: hourly `.json.gz` files exactly as GH Archive serves them (parallel, resumable downloader).
* **Bronze**: envelope parsed with an explicit schema, raw `payload` kept, lineage columns, corrupt lines
  quarantined (not dropped silently), partitioned by `event_date`.
* **Silver**: nested payloads flattened into ~30 typed columns, duplicates removed, bots flagged,
  partitioned by `event_date` **and** `event_type`, sorted by repo inside each partition.
* **Gold**: dbt staging views, intermediate tables and marts in DuckDB, with 30+ data tests.
* **Metrics**: every stage logs duration, rows in/out and bytes written.

Design choices are explained in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Results

<!-- RESULTS:START -->
Reference run: **one month (31 days, 744 hourly files) of synthetic GH Archive-format data, 27.9M events**,
on a 4-core / 16 GB Linux machine, PySpark in local mode. Re-run on real data to replace these numbers.

**Pipeline** (`python -m gitpulse report`)

| Stage | Time | Rows in | Rows out | Throughput | Written |
|---|---:|---:|---:|---:|---:|
| Bronze (raw JSON -> Parquet) | 5m 27s | 27,937,710 | 27,923,736 | 85k rows/s | 2.1 GB |
| Silver (flatten, dedupe, partition) | 3m 39s | 27,923,736 | 27,868,271 | 127k rows/s | 754 MB |
| dbt build (15 models, 1 seed, 31 tests) | 53s | | 8 marts | | |

13,974 corrupt lines were quarantined in bronze and 55,465 duplicate deliveries removed in silver.
The 3.2 GB of gzipped JSON became 754 MB of query-ready Parquet.

**Partitioning** ([full report](docs/BENCHMARKS.md), median of warm runs, same rows in both layouts)

| Query | DuckDB unpartitioned -> partitioned | Spark unpartitioned -> partitioned |
|---|---|---|
| Top starred repos on one day | 0.092s -> 0.020s (**4.5x**) | 0.396s -> 0.161s (**2.5x**) |
| Merged PRs per repo, one week | 0.215s -> 0.027s (**7.9x**) | 0.610s -> 0.250s (**2.4x**) |
| Pushes by hour, whole month | 0.078s -> 0.057s (1.4x) | 0.625s -> 0.295s (2.1x) |
| Full scan, no filter (control) | 0.063s -> 0.057s (1.1x) | 0.705s -> 0.459s (1.5x) |

The same one-day query run directly on the raw `.json.gz` files takes 1.50s: **73x slower** than partitioned Parquet.
<!-- RESULTS:END -->

## Quick start

### Option A: Docker (recommended, and the easiest way on Windows)

Needs [Docker Desktop](https://www.docker.com/products/docker-desktop/) with ~8 GB of memory assigned.

```bash
docker compose build

# Offline demo: 10 days of synthetic events in GH Archive format (~4.5M events, a few minutes)
docker compose run --rm gitpulse run-all --sample --days 10

# The real thing: a full month of GH Archive
docker compose run --rm gitpulse run-all --month 2025-01

# Laptop-friendly real data: 4 hours per day of the month
docker compose run --rm gitpulse run-all --month 2025-01 --hours 0,6,12,18

docker compose run --rm gitpulse report        # timings and row counts per stage
```

On Windows you can also run `.\scripts\run_windows.ps1` (add `-Month 2025-01` for real data).

### Option B: local Python (Linux, macOS or WSL2)

Needs Python 3.10+ and Java 17 (`java -version`).

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export PYTHONPATH=src

python -m gitpulse download --month 2025-01      # or: python -m gitpulse generate-sample --days 10
python -m gitpulse bronze
python -m gitpulse silver
python -m gitpulse enrich                        # optional, needs GITHUB_TOKEN (see below)
python -m gitpulse dbt                           # dbt build: models + tests
python -m gitpulse benchmark --rebuild           # partitioned vs unpartitioned, writes docs/BENCHMARKS.md
python -m gitpulse report
```

`make all MONTH=2025-01`, `make all-sample` and `make test` do the same with less typing.

> Native Windows Python works for DuckDB and dbt, but Spark on Windows needs Hadoop's `winutils.exe`
> to write Parquet. Use Docker or WSL2 to avoid that.

### Exploring the results

```bash
duckdb lake/gold/gitpulse.duckdb < analysis/example_queries.sql
duckdb -ui lake/gold/gitpulse.duckdb            # browser UI (DuckDB 1.2+)
cd dbt && dbt docs generate --profiles-dir . && dbt docs serve --profiles-dir .   # lineage graph
```

## Configuration

Copy `.env.example` to `.env`. Everything is optional.

| Variable | Default | Purpose |
|---|---|---|
| `GITHUB_TOKEN` | none | Enrichment via the GitHub API (5,000 requests/hour with a token, 60 without). A classic token with no scopes is enough. |
| `GITPULSE_SPARK_DRIVER_MEMORY` | `4g` (`6g` in Docker) | Spark runs in local mode, so this is the memory for the whole job. |
| `GITPULSE_SHUFFLE_PARTITIONS` | `64` | 2-4x your CPU cores works well for a month. |
| `GITPULSE_DUCKDB_MEMORY` | `4GB` | Memory limit for dbt / DuckDB. |
| `GITPULSE_RAW_DIR`, `GITPULSE_LAKE_PATH` | `data/raw`, `lake` | Where raw files and the lakehouse live. |

**Disk and time for a full month (real data):** GH Archive is a few GB of gzipped JSON per day, so a
whole month is tens of GB to download, and bronze plus silver Parquet add a similar amount again. Expect
the download to take an hour or more and Spark processing to take on the order of an hour on an 8-core
laptop. Check free disk space first, and use `--hours 0,6,12,18` (4 hours per day, ~6x less data) for a
first run. Raw files can be deleted once bronze is built.

### Where locations and languages come from

GH Archive events carry no geography and, since GitHub [slimmed Events API payloads in 2025](https://github.blog/changelog/2025-08-08-upcoming-changes-to-github-events-api-payloads/),
often no repo language or commit counts either. Months before that change (the default examples use
2025-01) have the full payloads; later months still process fine, the affected columns just come back null. GitPulse fills the gap two ways:

1. **Repo language** is harvested for free from `PullRequestEvent` payloads (`base.repo.language`) where
   present, and topped up from the GitHub API.
2. **Developer location** comes from GitHub profiles of the most active developers (`enrich` step, cached and
   rate-limit aware). `int_actor_locations` maps free text like "Bengaluru, Karnataka" or "New Delhi" to
   India, city and state with word-boundary regexes from `dbt/seeds/india_locations.csv` (so "Indiana" is
   not India).

The India ranking therefore covers developers with a public profile location, which is the honest
limitation of any GitHub geography analysis.

## Project layout

```
├── src/gitpulse/
│   ├── download.py          # parallel, resumable GH Archive downloader
│   ├── generate_sample.py   # synthetic GH Archive-format data for offline runs and tests
│   ├── bronze.py            # raw JSON -> bronze Parquet (+ quarantine)
│   ├── silver.py            # flatten, clean, dedupe -> partitioned silver Parquet
│   ├── enrich.py            # GitHub API: user locations, repo languages
│   ├── benchmark.py         # partitioned vs unpartitioned vs raw JSON, DuckDB and Spark
│   ├── metrics.py           # per-stage timing, row counts, bytes
│   ├── schemas.py           # explicit Spark schemas for the event envelope and payloads
│   ├── spark.py             # SparkSession tuned for one machine
│   └── __main__.py          # CLI: python -m gitpulse <command>
├── dbt/
│   ├── models/staging/      # views over silver Parquet, reference data, run metrics
│   ├── models/intermediate/ # repo x day activity, repo languages, actor locations
│   ├── models/marts/        # the answers
│   ├── seeds/               # India location patterns
│   └── tests/               # custom data tests
├── tests/                   # pytest: transforms, downloader, generator
├── analysis/                # example DuckDB queries
├── docs/                    # architecture and benchmark report
├── Dockerfile, docker-compose.yml, Makefile, scripts/
```

## Testing

```bash
make test            # or: PYTHONPATH=src pytest
```

* **Unit tests** (pytest + local Spark): corrupt-line quarantine, payload flattening, duplicate removal, bot
  detection, tolerance to the slimmer post-2025 payloads, downloader helpers, generator format.
* **Data tests** (dbt): uniqueness and not-null on every mart key, accepted values, stars in both halves add
  up to the total, India language shares sum to at most 100%.

## Ideas for extending it

* Swap Parquet for Delta Lake or Apache Iceberg to get ACID merges and time travel.
* Schedule the daily increment with Airflow or Dagster (each stage already takes `--start/--end`).
* Add a Streamlit or Evidence dashboard on top of `gitpulse.duckdb`.
* Run the same Spark jobs on a cluster (EMR / Dataproc / Databricks) against the full multi-year archive.

## Data source and license

Event data is from [GH Archive](https://www.gharchive.org/) by Ilya Grigorik, which records the public
GitHub timeline. GitHub profile data is fetched through the public REST API and subject to GitHub's terms.
