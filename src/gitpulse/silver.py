"""Silver layer: clean, flatten, deduplicate, partition by (event_date, event_type).

* Parses the per-type ``payload`` JSON and flattens the nested structs into plain columns.
* Casts types (timestamps, ints), normalises strings, splits ``owner/name``.
* Removes duplicate deliveries (same event id appears more than once in GH Archive).
* Flags bot accounts so analytics can exclude automated traffic.
* Writes Parquet partitioned by ``event_date`` and ``event_type`` and sorted by repo,
  so queries filtered by date / type / repo read only a fraction of the files.
"""
from __future__ import annotations

import argparse
from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import settings
from .metrics import dir_stats, track
from .schemas import PAYLOAD
from .spark import get_spark

BOT_PATTERN = r"(?i)(\[bot\]$|-bot$|^bot-|^dependabot|^renovate|^github-actions)"

SILVER_COLUMNS = [
    "event_id", "event_type", "created_at", "event_hour",
    "actor_id", "actor_login", "is_bot",
    "repo_id", "repo_name", "repo_owner", "repo_short_name", "org_login",
    "action", "ref", "ref_type",
    "push_size", "push_distinct_size",
    "pr_number", "pr_merged", "pr_additions", "pr_deletions", "pr_changed_files", "pr_base_language",
    "issue_number", "review_state", "fork_full_name", "release_tag",
    "_ingested_at", "event_date",
]


def transform(bronze: DataFrame) -> DataFrame:
    p = F.from_json("payload", PAYLOAD).alias("p")
    df = bronze.select("*", p)
    out = df.select(
        F.col("id").cast("long").alias("event_id"),
        F.trim("type").alias("event_type"),
        F.to_timestamp("created_at", "yyyy-MM-dd'T'HH:mm:ssX").alias("created_at"),
        F.col("actor.id").alias("actor_id"),
        F.lower(F.trim("actor.login")).alias("actor_login"),
        F.col("repo.id").alias("repo_id"),
        F.lower(F.trim("repo.name")).alias("repo_name"),
        F.lower(F.col("org.login")).alias("org_login"),
        F.col("p.action").alias("action"),
        F.regexp_replace("p.ref", r"^refs/(heads|tags)/", "").alias("ref"),
        F.col("p.ref_type").alias("ref_type"),
        F.col("p.size").alias("push_size"),
        F.col("p.distinct_size").alias("push_distinct_size"),
        F.coalesce("p.pull_request.number", "p.number").alias("pr_number"),
        F.col("p.pull_request.merged").alias("pr_merged"),
        F.col("p.pull_request.additions").alias("pr_additions"),
        F.col("p.pull_request.deletions").alias("pr_deletions"),
        F.col("p.pull_request.changed_files").alias("pr_changed_files"),
        F.col("p.pull_request.base.repo.language").alias("pr_base_language"),
        F.col("p.issue.number").alias("issue_number"),
        F.col("p.review.state").alias("review_state"),
        F.lower("p.forkee.full_name").alias("fork_full_name"),
        F.col("p.release.tag_name").alias("release_tag"),
        "_ingested_at",
        "event_date",
    )
    out = (out
           .withColumn("event_hour", F.hour("created_at"))
           .withColumn("repo_owner", F.split("repo_name", "/").getItem(0))
           .withColumn("repo_short_name", F.split("repo_name", "/").getItem(1))
           .withColumn("is_bot", F.coalesce(F.col("actor_login").rlike(BOT_PATTERN), F.lit(False)))
           # Non-PR events don't carry PR numbers; keep the coalesced number only where it means a PR.
           .withColumn("pr_number", F.when(F.col("event_type").startswith("PullRequest"), F.col("pr_number")))
           .withColumn("issue_number", F.coalesce("issue_number",
                                                  F.when(F.col("event_type") == "IssuesEvent", F.col("pr_number"))))
           .where(F.col("event_id").isNotNull() & F.col("created_at").isNotNull()
                  & F.col("repo_id").isNotNull() & F.col("actor_id").isNotNull()))
    # GH Archive occasionally delivers the same event twice. An event id belongs to one day,
    # so including event_date in the key keeps the shuffle local to each partition.
    out = out.dropDuplicates(["event_date", "event_id"])
    return out.select(*SILVER_COLUMNS)


def run(spark: SparkSession, bronze_dir: Path, out_dir: Path, start: date | None = None,
        end: date | None = None) -> None:
    bronze = spark.read.parquet(str(bronze_dir))
    if start:
        bronze = bronze.where(F.col("event_date") >= F.lit(start))
    if end:
        bronze = bronze.where(F.col("event_date") <= F.lit(end))

    with track("silver") as m:
        silver = transform(bronze)
        (silver
         .repartition("event_date", "event_type")
         .sortWithinPartitions("repo_id", "created_at")
         .write.mode("overwrite")
         .partitionBy("event_date", "event_type")
         .option("maxRecordsPerFile", 1_500_000)
         .parquet(str(out_dir)))

        dates = [r[0] for r in bronze.select("event_date").distinct().collect()]
        m.rows_in = bronze.count()
        m.rows_out = spark.read.parquet(str(out_dir)).where(F.col("event_date").isin(dates)).count()
        m.files_out, m.bytes_out = dir_stats(out_dir)
        m.extra.update(dropped_rows=m.rows_in - m.rows_out, days=len(dates))
        print(f"Silver: {m.rows_out:,} clean events ({m.rows_in - m.rows_out:,} duplicates / invalid removed)")


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--start", type=date.fromisoformat)
    p.add_argument("--end", type=date.fromisoformat)
    a = p.parse_args(argv)
    spark = get_spark("gitpulse-silver")
    try:
        run(spark, settings.bronze_dir, settings.silver_dir, a.start, a.end)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
