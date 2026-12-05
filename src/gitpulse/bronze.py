"""Bronze layer: raw GH Archive JSON -> typed envelope Parquet, partitioned by date.

* Reads gzipped JSON-lines as text (Spark decompresses .gz natively; each file is one task).
* Parses the event envelope with an explicit schema; ``payload`` is kept as raw JSON.
* Lines that do not parse (truncated / corrupt) are written to a quarantine table
  instead of silently disappearing, so data loss is measurable.
* Adds lineage columns: source file, ingestion time, GH Archive file date and hour.
* Writes Parquet (zstd) partitioned by ``event_date`` with dynamic partition overwrite,
  so re-running any day is idempotent.
"""
from __future__ import annotations

import argparse
import re
from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import settings
from .metrics import dir_stats, track
from .schemas import RAW_EVENT
from .spark import get_spark

FILE_RE = re.compile(r"(\d{4}-\d{2}-\d{2})-(\d{1,2})\.json\.gz$")


def list_raw_files(raw_dir: Path, start: date | None = None, end: date | None = None) -> list[str]:
    files = []
    for p in sorted(Path(raw_dir).glob("*.json.gz")):
        m = FILE_RE.search(p.name)
        if not m:
            continue
        d = date.fromisoformat(m.group(1))
        if (start and d < start) or (end and d > end):
            continue
        files.append(str(p.resolve()))
    return files


def parse_raw(lines: DataFrame) -> DataFrame:
    """``lines`` has a ``value`` column (one JSON document per row) and ``_source_file``."""
    parsed = lines.select(
        F.from_json("value", RAW_EVENT, {"mode": "PERMISSIVE"}).alias("e"),
        "value",
        "_source_file",
    )
    fname = F.regexp_extract("_source_file", r"(\d{4}-\d{2}-\d{2})-(\d{1,2})\.json\.gz", 1)
    fhour = F.regexp_extract("_source_file", r"(\d{4}-\d{2}-\d{2})-(\d{1,2})\.json\.gz", 2)
    return parsed.select(
        "e.*",
        "value",
        "_source_file",
        F.current_timestamp().alias("_ingested_at"),
        F.to_date(fname).alias("event_date"),
        fhour.cast("int").alias("archive_hour"),
    ).withColumn(
        "_is_valid",
        F.col("id").isNotNull() & F.col("type").isNotNull() & F.col("created_at").isNotNull(),
    )


def run(spark: SparkSession, raw_dir: Path, out_dir: Path, start: date | None = None,
        end: date | None = None) -> None:
    files = list_raw_files(raw_dir, start, end)
    if not files:
        raise SystemExit(f"No GH Archive files found in {raw_dir}. Run `download` or `generate-sample` first.")
    print(f"Bronze: {len(files)} raw files")
    quarantine_dir = out_dir.parent / "quarantine"

    with track("bronze") as m:
        lines = spark.read.text(files).withColumn("_source_file", F.input_file_name())
        events = parse_raw(lines)

        good = events.where("_is_valid").drop("_is_valid", "value")
        (good.repartition("event_date")  # roughly one writer per day; AQE splits big ones
             .write.mode("overwrite").partitionBy("event_date")
             .option("maxRecordsPerFile", 2_000_000)
             .parquet(str(out_dir)))

        bad = events.where(~F.col("_is_valid")).select("value", "_source_file", "_ingested_at", "event_date")
        bad.write.mode("overwrite").partitionBy("event_date").parquet(str(quarantine_dir))

        dates = sorted({FILE_RE.search(f).group(1) for f in files})
        date_filter = F.col("event_date").isin(dates)
        rows_out = spark.read.parquet(str(out_dir)).where(date_filter).count()
        rows_bad = spark.read.parquet(str(quarantine_dir)).where(date_filter).count()

        m.rows_in = rows_out + rows_bad
        m.rows_out = rows_out
        m.files_out, m.bytes_out = dir_stats(out_dir)
        raw_bytes = sum(Path(f).stat().st_size for f in files)
        m.extra.update(input_files=len(files), input_bytes_gz=raw_bytes, quarantined_rows=rows_bad,
                       dates=[dates[0], dates[-1]])
        print(f"Bronze: {rows_out:,} valid events, {rows_bad:,} quarantined")


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--start", type=date.fromisoformat)
    p.add_argument("--end", type=date.fromisoformat)
    a = p.parse_args(argv)
    spark = get_spark("gitpulse-bronze")
    try:
        run(spark, settings.raw_dir, settings.bronze_dir, a.start, a.end)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
