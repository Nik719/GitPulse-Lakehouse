"""GitPulse command line.

    python -m gitpulse download --month 2025-01            # real GH Archive data
    python -m gitpulse generate-sample --days 7            # offline synthetic data
    python -m gitpulse bronze                              # raw json.gz -> bronze parquet
    python -m gitpulse silver                              # bronze -> clean, partitioned silver
    python -m gitpulse enrich                              # GitHub API: locations + languages
    python -m gitpulse dbt                                 # dbt build -> gold marts in DuckDB
    python -m gitpulse benchmark                           # partitioned vs unpartitioned
    python -m gitpulse report                              # metrics of the last run
    python -m gitpulse run-all --month 2025-01             # everything, end to end
"""
from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
from datetime import date

from .config import PROJECT_ROOT, settings
from .metrics import RUN_ID, print_report, track


def ensure_reference_tables() -> None:
    """dbt reads these paths unconditionally; create empty, typed tables if enrichment never ran."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    empty = {
        "actor_profiles": pa.schema([("login", pa.string()), ("actor_id", pa.int64()), ("location", pa.string()),
                                     ("company", pa.string()), ("followers", pa.int64()), ("source", pa.string()),
                                     ("fetched_at", pa.string())]),
        "repo_metadata": pa.schema([("repo_name", pa.string()), ("repo_id", pa.int64()), ("language", pa.string()),
                                    ("stargazers_count", pa.int64()), ("source", pa.string()),
                                    ("fetched_at", pa.string())]),
    }
    for name, schema in empty.items():
        d = settings.reference_dir / name
        d.mkdir(parents=True, exist_ok=True)
        if not any(d.glob("*.parquet")):
            pq.write_table(schema.empty_table(), d / "part-empty.parquet")
    settings.metrics_file.parent.mkdir(parents=True, exist_ok=True)
    settings.metrics_file.touch(exist_ok=True)


def run_dbt(args: list[str] | None = None) -> None:
    ensure_reference_tables()
    dbt_dir = PROJECT_ROOT / "dbt"
    env = {**os.environ, "GITPULSE_LAKE_PATH": settings.lake_dir.as_posix()}
    settings.gold_db.parent.mkdir(parents=True, exist_ok=True)
    exe = shutil.which("dbt") or "dbt"
    cmd = [exe, *(args or ["build"]), "--project-dir", str(dbt_dir), "--profiles-dir", str(dbt_dir)]
    print("$", " ".join(cmd))
    with track("dbt_build") as m:
        subprocess.run(cmd, check=True, env=env, cwd=dbt_dir)
        import duckdb
        con = duckdb.connect(str(settings.gold_db), read_only=True)
        tables = con.execute("select table_name, estimated_size from duckdb_tables() "
                             "where schema_name like '%marts%'").fetchall()
        con.close()
        m.rows_out = int(sum(t[1] or 0 for t in tables))
        m.extra["marts"] = {t[0]: t[1] for t in tables}


def main(argv: list[str] | None = None) -> None:
    argv = list(sys.argv[1:] if argv is None else argv)
    if not argv or argv[0] in ("-h", "--help"):
        print(__doc__)
        return
    cmd, rest = argv[0], argv[1:]

    if cmd == "download":
        from . import download
        download.main(rest)
    elif cmd == "generate-sample":
        from . import generate_sample
        generate_sample.main(rest)
    elif cmd == "bronze":
        from . import bronze
        bronze.main(rest)
    elif cmd == "silver":
        from . import silver
        silver.main(rest)
    elif cmd == "enrich":
        from . import enrich
        enrich.main(rest)
    elif cmd == "dbt":
        run_dbt(rest or None)
    elif cmd == "benchmark":
        from . import benchmark
        benchmark.main(rest)
    elif cmd == "report":
        print_report()
    elif cmd == "run-all":
        run_all(rest)
    else:
        print(f"Unknown command {cmd!r}\n{__doc__}")
        sys.exit(2)


def run_all(argv: list[str]) -> None:
    p = argparse.ArgumentParser(prog="gitpulse run-all")
    src = p.add_mutually_exclusive_group()
    src.add_argument("--month", help="download this GH Archive month first, e.g. 2025-01")
    src.add_argument("--sample", action="store_true", help="generate synthetic data instead of downloading")
    p.add_argument("--hours", default="all", help="hours to download per day, e.g. 0,6,12,18")
    p.add_argument("--days", type=int, default=7, help="days of sample data (with --sample)")
    p.add_argument("--events-per-hour", type=int, default=20_000)
    p.add_argument("--enrich", action="store_true", help="call the GitHub API for locations/languages")
    p.add_argument("--skip-benchmark", action="store_true")
    a = p.parse_args(argv)

    from . import bronze, silver
    from .spark import get_spark

    start = end = None
    if a.month:
        from . import download
        start, end = download.month_bounds(a.month)
        download.download(start, end, download.parse_hours(a.hours), settings.raw_dir)
    elif a.sample:
        from datetime import timedelta
        from . import generate_sample
        start = date(2025, 1, 1)
        end = start + timedelta(days=a.days - 1)
        with track("generate_sample") as m:
            m.rows_out = generate_sample.generate(start, end, list(range(24)), a.events_per_hour,
                                                  settings.raw_dir, settings.reference_dir)

    spark = get_spark("gitpulse-pipeline")
    try:
        bronze.run(spark, settings.raw_dir, settings.bronze_dir, start, end)
        silver.run(spark, settings.bronze_dir, settings.silver_dir, start, end)
    finally:
        spark.stop()

    if a.enrich:
        from . import enrich
        enrich.run(3000, 1500)
    run_dbt()
    if not a.skip_benchmark:
        from . import benchmark
        benchmark.run(rebuild=True)
    print_report(run_id=RUN_ID)


if __name__ == "__main__":
    main()
