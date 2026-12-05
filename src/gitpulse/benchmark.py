"""Measure how much partitioning + Parquet speed up queries.

Builds an unpartitioned, unsorted copy of silver (same rows, same columns, same
compression) and runs identical queries against both layouts with DuckDB and Spark.
Optionally adds the raw ``.json.gz`` files as a third baseline: what you'd be stuck
with without a lakehouse.

For each query we record the median of N runs and how many files / bytes the layout
forces the engine to consider after partition pruning. Results go to
``lake/_metrics/benchmarks.jsonl`` and a readable ``docs/BENCHMARKS.md``.
"""
from __future__ import annotations

import argparse
import json
import platform
import statistics
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from .config import PROJECT_ROOT, settings
from .metrics import dir_stats, human_bytes, track


def _dates(silver: Path) -> list[str]:
    return sorted(p.name.split("=", 1)[1] for p in silver.glob("event_date=*"))


def build_unpartitioned(silver: Path, out: Path) -> None:
    from .spark import get_spark
    spark = get_spark("gitpulse-benchmark-prep")
    try:
        df = spark.read.parquet(str(silver))
        _, size = dir_stats(silver)
        n_files = max(1, round(size / (128 * 1024 * 1024)))
        # Random shuffle: no clustering by date/type/repo, like appending files as they arrive.
        with track("benchmark_prep") as m:
            df.repartition(n_files).write.mode("overwrite").parquet(str(out))
            m.rows_out = spark.read.parquet(str(out)).count()
            m.files_out, m.bytes_out = dir_stats(out)
    finally:
        spark.stop()


def queries(dates: list[str]) -> list[dict]:
    day = dates[len(dates) // 2]
    week = dates[:7]
    return [
        {"id": "Q1", "name": "Top starred repos on one day",
         "filter": {"event_date": [day], "event_type": ["WatchEvent"]},
         "sql": f"""select repo_name, count(*) stars from {{src}}
                    where event_date = DATE '{day}' and event_type = 'WatchEvent'
                    group by 1 order by 2 desc limit 10"""},
        {"id": "Q2", "name": "Merged PRs per repo, first week",
         "filter": {"event_date": week, "event_type": ["PullRequestEvent"]},
         "sql": f"""select repo_name, count(*) merged from {{src}}
                    where event_date between DATE '{week[0]}' and DATE '{week[-1]}'
                      and event_type = 'PullRequestEvent' and action = 'closed' and pr_merged
                    group by 1 order by 2 desc limit 10"""},
        {"id": "Q3", "name": "Pushes by hour, whole period",
         "filter": {"event_date": dates, "event_type": ["PushEvent"]},
         "sql": """select event_hour, sum(push_size) commits from {src}
                   where event_type = 'PushEvent' group by 1 order by 1"""},
        {"id": "Q4", "name": "Events per type, full scan (control)",
         "filter": {"event_date": dates, "event_type": None},
         "sql": "select event_type, count(*) n from {src} group by 1 order by 2 desc"},
    ]


def pruned_stats(silver: Path, flt: dict) -> tuple[int, int]:
    files = 0
    size = 0
    for d in flt["event_date"]:
        base = silver / f"event_date={d}"
        types = flt["event_type"] or [p.name.split("=", 1)[1] for p in base.glob("event_type=*")]
        for t in types:
            f, b = dir_stats(base / f"event_type={t}")
            files += f
            size += b
    return files, size


def _time(fn, repeats: int) -> float:
    fn()  # warm-up (file listing, JIT, OS cache) is not counted
    samples = []
    for _ in range(repeats):
        t0 = time.perf_counter()
        fn()
        samples.append(time.perf_counter() - t0)
    return statistics.median(samples)


def run(repeats: int = 3, engines: tuple[str, ...] = ("duckdb", "spark"), include_raw: bool = True,
        rebuild: bool = False) -> list[dict]:
    silver = settings.silver_dir
    flat = settings.silver_unpartitioned_dir
    if rebuild or not any(flat.glob("*.parquet")):
        build_unpartitioned(silver, flat)
    dates = _dates(silver)
    qs = queries(dates)
    flat_files, flat_bytes = dir_stats(flat)

    layouts = {
        "partitioned": f"read_parquet('{silver.as_posix()}/*/*/*.parquet', hive_partitioning=true)",
        "unpartitioned": f"read_parquet('{flat.as_posix()}/*.parquet')",
    }
    raw_files = sorted(settings.raw_dir.glob("*.json.gz"))
    results: list[dict] = []

    with track("benchmark") as m:
        if "duckdb" in engines:
            con = duckdb.connect()
            for q in qs:
                for layout, src in layouts.items():
                    sql = q["sql"].format(src=src)
                    secs = _time(lambda: con.execute(sql).fetchall(), repeats)
                    files, size = pruned_stats(silver, q["filter"]) if layout == "partitioned" else (flat_files, flat_bytes)
                    results.append(dict(engine="duckdb", query=q["id"], name=q["name"], layout=layout,
                                        seconds=round(secs, 4), files_scanned=files, bytes_scanned=size))
                    print(f"  duckdb {q['id']} {layout:<13} {secs:8.3f}s  files={files}")

        if "spark" in engines:
            from .spark import get_spark
            spark = get_spark("gitpulse-benchmark")
            try:
                spark.read.parquet(str(silver)).createOrReplaceTempView("events_partitioned")
                spark.read.parquet(str(flat)).createOrReplaceTempView("events_unpartitioned")
                for q in qs:
                    for layout in ("partitioned", "unpartitioned"):
                        sql = q["sql"].format(src=f"events_{layout}")
                        secs = _time(lambda: spark.sql(sql).collect(), repeats)
                        files, size = pruned_stats(silver, q["filter"]) if layout == "partitioned" else (flat_files, flat_bytes)
                        results.append(dict(engine="spark", query=q["id"], name=q["name"], layout=layout,
                                            seconds=round(secs, 4), files_scanned=files, bytes_scanned=size))
                        print(f"  spark  {q['id']} {layout:<13} {secs:8.3f}s  files={files}")
            finally:
                spark.stop()

        if include_raw and raw_files and "duckdb" in engines:
            # Same Q1 directly on gzipped JSON: the "no lakehouse" baseline.
            q = qs[0]
            day = q["filter"]["event_date"][0]
            day_files = [p.as_posix() for p in raw_files if p.name.startswith(day + "-")]
            src = ("(select repo.name as repo_name, type as event_type, "
                   "cast(substr(created_at, 1, 10) as date) as event_date "
                   f"from read_json({day_files!r}, format='newline_delimited', ignore_errors=true, "
                   "columns={'type':'VARCHAR','repo':'STRUCT(name VARCHAR)','created_at':'VARCHAR'}))")
            sql = q["sql"].format(src=src)
            con = duckdb.connect()
            secs = _time(lambda: con.execute(sql).fetchall(), max(1, repeats - 2))
            results.append(dict(engine="duckdb", query=q["id"], name=q["name"], layout="raw json.gz (1 day)",
                                seconds=round(secs, 4), files_scanned=len(day_files),
                                bytes_scanned=sum(Path(f).stat().st_size for f in day_files)))
            print(f"  duckdb {q['id']} raw-json      {secs:8.3f}s  files={len(day_files)}")

        m.rows_out = len(results)

    _persist(results, dates)
    return results


def _persist(results: list[dict], dates: list[str]) -> None:
    stamp = datetime.now(timezone.utc).isoformat(timespec="seconds")
    out = settings.lake_dir / "_metrics" / "benchmarks.jsonl"
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "a", encoding="utf-8") as fh:
        for r in results:
            fh.write(json.dumps({**r, "run_at": stamp}) + "\n")

    rows = duckdb.connect().execute(f"select count(*), count(distinct event_type) from read_parquet("
                      f"'{settings.silver_dir.as_posix()}/*/*/*.parquet', hive_partitioning=true)").fetchone()
    lines = [
        "# Benchmarks: partitioned vs unpartitioned Parquet",
        "",
        f"_Generated {stamp} by `python -m gitpulse benchmark` on {platform.system()} "
        f"({platform.machine()}), {rows[0]:,} silver rows across {len(dates)} days ({dates[0]} to {dates[-1]})._",
        "",
        "Both layouts hold the same rows and columns with zstd compression. *Partitioned* is "
        "`event_date=/event_type=` directories sorted by repo; *unpartitioned* is the same data "
        "randomly shuffled into ~128 MB files. Times are the median of several warm runs.",
        "",
        "| Engine | Query | Layout | Median time | Files read | Data considered | Speed-up |",
        "|---|---|---|---:|---:|---:|---:|",
    ]
    base = {(r["engine"], r["query"]): r["seconds"] for r in results if r["layout"] == "unpartitioned"}
    parted = {(r["engine"], r["query"]): r["seconds"] for r in results if r["layout"] == "partitioned"}
    for r in results:
        b = base.get((r["engine"], r["query"]))
        part = parted.get((r["engine"], r["query"]))
        if r["layout"].startswith("raw") and part:
            speed = f"{r['seconds'] / part:,.0f}x slower than partitioned"
        elif r["layout"] == "unpartitioned":
            speed = "baseline"
        elif b and r["seconds"]:
            speed = f"{b / r['seconds']:.2f}x"
        else:
            speed = "-"
        lines.append(f"| {r['engine']} | {r['query']}: {r['name']} | {r['layout']} | {r['seconds']:.3f}s | "
                     f"{r['files_scanned']:,} | {human_bytes(r['bytes_scanned'])} | {speed} |")
    headline = []
    for (engine, qid), t in sorted(parted.items()):
        if qid in ("Q1", "Q2", "Q3") and base.get((engine, qid)):
            headline.append(f"- {engine} {qid}: **{base[(engine, qid)] / t:.1f}x faster** with partitioning "
                            f"({base[(engine, qid)]:.3f}s -> {t:.3f}s)")
    raw = [r for r in results if r["layout"].startswith("raw")]
    if raw and parted.get(("duckdb", "Q1")):
        headline.append(f"- Same Q1 on raw `.json.gz`: {raw[0]['seconds']:.2f}s, "
                        f"**{raw[0]['seconds'] / parted[('duckdb', 'Q1')]:,.0f}x slower** than partitioned Parquet")
    lines += ["", "## Headline", "", *headline]
    lines += [
        "",
        "**Reading the table.** Q1 and Q2 filter on the partition columns, so the partitioned layout "
        "skips most directories without opening them. Q3 filters only on event type, so it still prunes "
        "every non-push directory. Q4 has no filter and is the honest control: partitioning can't help a "
        "full scan, and any gap there comes from file count, not pruning. The raw JSON row shows the cost "
        "of querying GH Archive files directly, before the bronze/silver layers exist.",
        "",
    ]
    doc = PROJECT_ROOT / "docs" / "BENCHMARKS.md"
    doc.parent.mkdir(parents=True, exist_ok=True)
    doc.write_text("\n".join(lines), encoding="utf-8")
    print(f"Benchmark report written to {doc}")


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--engines", default="duckdb,spark")
    p.add_argument("--no-raw", action="store_true", help="skip the raw JSON baseline")
    p.add_argument("--rebuild", action="store_true", help="rebuild the unpartitioned copy")
    a = p.parse_args(argv)
    run(a.repeats, tuple(a.engines.split(",")), not a.no_raw, a.rebuild)


if __name__ == "__main__":
    main()
